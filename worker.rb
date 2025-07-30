require 'json'
require 'async/reactor'
require 'async/http/internet'
require_relative 'config/initializers/connections'
require_relative 'db'

PAYMENT_PROCESSORS = {
  default: ENV.fetch('DEFAULT_PROCESSOR_URL', 'http://payment-processor-default:8080'),
  fallback: ENV.fetch('FALLBACK_PROCESSOR_URL', 'http://payment-processor-fallback:8080')
}.freeze

def save_payment(amount, correlation_id, processor_used, processed_at)
  Payment.create(
    amount: amount,
    correlation_id: correlation_id,
    status: 'success',
    processor_used: processor_used,
    processed_at: processed_at
  )
end

def send_payment_to_processor(internet, processor_base_url, payload)
  internet.post("#{processor_base_url}/payments", { 'Content-Type' => 'application/json' }, payload)
end

Async do
  internet = Async::HTTP::Internet.new

  loop do
    _queue, job = REDIS.brpop('payment_queue', timeout: 1)

    next unless job

    payment_data = JSON.parse(job)
    correlation_id = payment_data['correlationId']

    retries = 0
    max_retries = 1
    processed = false

    while retries < max_retries && !processed
      response = nil
      begin
        processed_at = Time.now
        payload = payment_data.merge(processed_at: processed_at).to_json

        response = send_payment_to_processor(internet, PAYMENT_PROCESSORS[:default], payload)

        raise "Default processor failed with status: #{response.status}" unless response.success?

        save_payment(payment_data['amount'], correlation_id, 'default', processed_at)
        processed = true
        REDIS.del("correlation_id:#{correlation_id}")
      rescue StandardError
        response&.close

        begin
          processed_at = Time.now
          payload = payment_data.merge(processed_at: processed_at).to_json
          response = send_payment_to_processor(internet, PAYMENT_PROCESSORS[:fallback], payload)

          raise "Fallback processor also failed with status: #{response.status}" unless response.success?

          save_payment(payment_data['amount'], correlation_id, 'fallback', processed_at)
          processed = true
        rescue StandardError
          retries += 1
          sleep(1 * retries)
        end
      ensure
        response&.close
      end
    end

    unless processed
      REDIS.rpush('payment_queue', job)
    end
  end
ensure
  internet&.close
end
