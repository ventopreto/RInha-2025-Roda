require "json"
require "async/reactor"
require "async/http/internet"
require_relative "config/initializers/connections"
require_relative "db"

puts "Worker: Initializing..."

PAYMENT_PROCESSORS = {
  default: ENV.fetch('DEFAULT_PROCESSOR_URL', 'http://payment-processor-default:8080'),
  fallback: ENV.fetch('FALLBACK_PROCESSOR_URL', 'http://payment-processor-fallback:8080')
}.freeze

Async::Reactor.run do |task|
  puts "Worker: Async reactor started."
  internet = Async::HTTP::Internet.new

  loop do
    _queue, job = REDIS.brpop("payment_queue", timeout: 1)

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

        # Try default processor
        response = internet.post("#{PAYMENT_PROCESSORS[:default]}/payments", {'Content-Type' => 'application/json'}, payload)

        if response.success?
          Payment.create(
            amount: payment_data['amount'],
            correlation_id: correlation_id,
            status: 'success',
            processor_used: 'default',
            processed_at: processed_at
          )
          processed = true
          REDIS.del("correlation_id:#{correlation_id}")
        else
          raise "Default processor failed with status: #{response.status}"
        end
      rescue => e
        puts "Error processing with default processor: #{e.message}. Trying fallback."
        response&.close

        # Try fallback processor
        begin
          processed_at = Time.now
          payload = payment_data.merge(processed_at: processed_at).to_json
          response = internet.post("#{PAYMENT_PROCESSORS[:fallback]}/payments", {'Content-Type' => 'application/json'}, payload)

          if response.success?
            Payment.create(
              amount: payment_data['amount'],
              correlation_id: correlation_id,
              status: 'success',
              processor_used: 'fallback',
              processed_at: processed_at
            )
            processed = true
          else
            raise "Fallback processor also failed with status: #{response.status}"
          end
        rescue => e_fallback
          puts "Error processing with fallback processor: #{e_fallback.message}"
          retries += 1
          sleep(2 ** retries)
        end
      ensure
        response&.close
      end
    end

    # If not processed after all retries, requeue it.
    # A better approach would be a Dead Letter Queue (DLQ)
    unless processed
      puts "Could not process payment for correlation_id: #{correlation_id}. Re-queueing."
      REDIS.lpush("payment_queue", job)
    end
  end
ensure
  internet&.close
  puts "Worker: Async reactor finished."
end
