# frozen_string_literal: true

require 'json'
require 'async/reactor'
require 'async/http/internet'
require 'async/task'
require_relative 'config/initializers/connections'
require_relative 'config/initializers/logger'
require_relative 'db'
require_relative 'lib/health_checker'

class PaymentWorker
  PAYMENT_PROCESSORS = {
    default: ENV.fetch('DEFAULT_PROCESSOR_URL', 'http://payment-processor-default:8080'),
    fallback: ENV.fetch('FALLBACK_PROCESSOR_URL', 'http://payment-processor-fallback:8080')
  }.freeze

  MAX_RETRIES = ENV.fetch('MAX_RETRIES', 3).to_i
  INITIAL_RETRY_DELAY = ENV.fetch('INITIAL_RETRY_DELAY', 1).to_i

  def initialize(redis_conn, internet_client)
    @redis = redis_conn
    @internet = internet_client
    @health_checker = HealthChecker.new(@internet, PAYMENT_PROCESSORS)
  end

  def run
    @health_checker.start

    semaphore = Async::Semaphore.new(ENV.fetch('WORKER_CONCURRENCY', 6).to_i)

    loop do
      _queue, job = @redis.brpop('payment_queue', timeout: 1)
      next unless job

      semaphore.async do
        handle_job(job)
      end
    end
  end

  private

  def handle_job(job)
    payment_data = JSON.parse(job)
    correlation_id = payment_data['correlationId']

    retries = 0
    processed = false

    while retries < MAX_RETRIES && !processed
      processed = process_payment(payment_data)
      break if processed

      retries += 1
      delay = INITIAL_RETRY_DELAY * (2**retries)
      Async::Task.current.sleep(delay)
    end

    return if processed

    LOG.warn("Failed to process payment #{correlation_id} after all retries. Re-queueing.")
    @redis.rpush('payment_queue', job)
  end

  def process_payment(payment_data)
    processors_to_try = @health_checker.healthy_processors

    if processors_to_try.empty?
      LOG.warn('No healthy processors available. Skipping payment attempt.')
      return false
    end

    processors_to_try.each do |processor_name|
      response = nil
      begin
        payload = payment_data.merge(requestedAt: Time.now.iso8601(3))
        processor_url = PAYMENT_PROCESSORS[processor_name]

        response = send_payment_to_processor(processor_url, payload.to_json)
        next unless response.success?

        save_payment(payload, processor_name)
        return true
      rescue Sequel::UniqueConstraintViolation
        return true
      ensure
        response&.close
      end
    end

    false
  end

  def send_payment_to_processor(processor_base_url, payload)
    @internet.post("#{processor_base_url}/payments", { 'Content-Type' => 'application/json' }, payload)
  end

  def save_payment(payload, processor_used)
    DB.transaction do
      Payment.create(
        amount: payload['amount'],
        correlation_id: payload['correlationId'].to_s,
        status: 'success',
        processor_used: processor_used,
        processed_at: payload['requestedAt']
      )
    end
  end
end

Async do
  internet = Async::HTTP::Internet.new
  worker = PaymentWorker.new(REDIS, internet)
  worker.run
ensure
  internet&.close
end
