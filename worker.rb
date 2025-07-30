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

def process_payment(internet, payment_data)
  processors_to_try = %i[default fallback]

  processors_to_try.each do |processor_name|
    response = nil
    begin
      processed_at = Time.now
      payload = payment_data.merge(processed_at: processed_at).to_json
      processor_url = PAYMENT_PROCESSORS[processor_name]

      response = send_payment_to_processor(internet, processor_url, payload)
      next unless response.success?

      save_payment(payment_data['amount'], payment_data['correlationId'], processor_name.to_s, processed_at)
      REDIS.del("correlation_id:#{payment_data['correlationId']}")
      return true # Success
    rescue StandardError => e
      puts "Error with processor #{processor_name}: #{e.message}"
      next
    ensure
      response&.close
    end
  end

  false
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
      processed = process_payment(internet, payment_data)
      break if processed

      retries += 1
      sleep(1 * retries)
    end

    unless processed
      puts "Failed to process payment #{correlation_id} after all retries. Re-queueing."
      REDIS.rpush('payment_queue', job)
    end
  end
ensure
  internet&.close
end
