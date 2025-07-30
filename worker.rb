require 'json'
require 'async/reactor'
require 'async/http/internet'
require_relative 'config/initializers/connections'
require_relative 'db'

PAYMENT_PROCESSORS = {
  default: ENV.fetch('DEFAULT_PROCESSOR_URL', 'http://payment-processor-default:8080'),
  fallback: ENV.fetch('FALLBACK_PROCESSOR_URL', 'http://payment-processor-fallback:8080')
}.freeze

Async::Reactor.run do |task|
  puts 'Worker: Async reactor started.'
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

        response = internet.post("#{PAYMENT_PROCESSORS[:default]}/payments", { 'Content-Type' => 'application/json' },
                                 payload)

        raise "Default processor failed with status: #{response.status}" unless response.success?

        Payment.create(
          amount: payment_data['amount'],
          correlation_id: correlation_id,
          status: 'success',
          processor_used: 'default',
          processed_at: processed_at
        )
        processed = true
        REDIS.del("correlation_id:#{correlation_id}")
      rescue StandardError => e
        response&.close

        begin
          processed_at = Time.now
          payload = payment_data.merge(processed_at: processed_at).to_json
          response = internet.post("#{PAYMENT_PROCESSORS[:fallback]}/payments", { 'Content-Type' => 'application/json' },
                                   payload)

          raise "Fallback processor also failed with status: #{response.status}" unless response.success?

          Payment.create(
            amount: payment_data['amount'],
            correlation_id: correlation_id,
            status: 'success',
            processor_used: 'fallback',
            processed_at: processed_at
          )
          processed = true
        rescue StandardError => e_fallback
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
