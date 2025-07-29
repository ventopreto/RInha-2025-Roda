require "async/redis"
require "json"
require_relative "db"
require "async/reactor"
require "async/http/internet"

REDIS_URL = ENV.fetch("REDIS_URL")

puts "Worker: Database URL: #{DB}"

PAYMENT_PROCESSORS = {
  default: 'http://payment-processor-default:8080',
  fallback: 'http://payment-processor-fallback:8080'
}.freeze

Async::Reactor.run do |task|
  puts "Worker: Async::Reactor.run block started."
  endpoint = Async::Redis::Endpoint.parse(REDIS_URL)
  redis = Async::Redis::Client.new(endpoint)
  internet = Async::HTTP::Internet.new

  loop do
    _queue, job = redis.brpop("payment_queue", timeout: 1)

    unless job
      next
    end

    payment_data = JSON.parse(job)
    correlation_id = payment_data['correlationId']

    retries = 0
    max_retries = 1
    processed = false

    while retries < max_retries && !processed
      processor_to_try = :default
      response = nil

      begin
        processed_at = Time.now
        payload = payment_data.merge(processed_at: processed_at).to_json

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
          redis.del("correlation_id:#{correlation_id}")
        else
          raise "Default processor failed with status: #{response.status}"
        end
      rescue => e
        response&.close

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
            raise "Fallback processor failed with status: #{response.status}"
          end
        rescue => e_fallback
          retries += 1
          sleep(2 ** retries)
        end
      ensure
        response&.close
      end
    end

    unless processed
      redis.lpush("payment_queue", job)
    end
  end
ensure
  internet&.close
  redis&.close
end
