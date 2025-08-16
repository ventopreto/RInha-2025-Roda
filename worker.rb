# frozen_string_literal: true

require 'json'
require 'async/reactor'
require 'async/http/internet'
require 'async/task'
require_relative 'config/initializers/connections'
require_relative 'db'
class PaymentWorker
  PAYMENT_PROCESSORS = {
    default: ENV.fetch('DEFAULT_PROCESSOR_URL', 'http://payment-processor-default:8080'),
    fallback: ENV.fetch('FALLBACK_PROCESSOR_URL', 'http://payment-processor-fallback:8080')
  }.freeze

  MAX_RETRIES = ENV.fetch('MAX_RETRIES', 3).to_i
  INITIAL_RETRY_DELAY = ENV.fetch('INITIAL_RETRY_DELAY', 0.005).to_i
  WORKER_CONCURRENCY = ENV.fetch('WORKER_CONCURRENCY', 5).to_i

  def initialize(redis_conn, internet_client)
    @redis = redis_conn
    @internet = internet_client
  end

  def run
    semaphore = Async::Semaphore.new(WORKER_CONCURRENCY)

    loop do
      job = find_job
      next unless job

      semaphore.async do
        handle_job(job)
      end
    end
  end

  private

  def find_job
    _queue, job = @redis.brpop('payment_queue', timeout: 1)
    job
  end

  def handle_job(job)
    payment_data = JSON.parse(job)
    processed = process_job_with_retries(payment_data)

    handle_failure(job, payment_data['correlationId']) unless processed
  end

  def process_job_with_retries(payment_data)
    retries = 0
    while retries < MAX_RETRIES
      return true if attempt_payment(payment_data)

      retries += 1
      delay = INITIAL_RETRY_DELAY * (1*retries)
      Async::Task.current.sleep(delay)
    end
    false
  end

  def attempt_payment(payment_data)
    [:default, :fallback].any? do |processor_name|
      try_processor(processor_name, payment_data)
    end
  end

  def try_processor(processor_name, payment_data)
    response = nil
    begin
      payload = payment_data.merge(requestedAt: Time.now.iso8601(3))
      processor_url = PAYMENT_PROCESSORS[processor_name]

      response = send_payment_to_processor(processor_url, payload.to_json)
      return false unless response.success?

      handle_successful_payment(payload, processor_name)
      return true
    rescue Sequel::UniqueConstraintViolation
      return true
    ensure
      response&.close
    end
  end

  def send_payment_to_processor(processor_base_url, payload)
    @internet.post("#{processor_base_url}/payments", { 'Content-Type' => 'application/json' }, payload)
  end

  def handle_successful_payment(payload, processor_used)
    DB.transaction do
      Payment.create(
        amount: payload['amount'],
        correlation_id: payload['correlationId'].to_s,
        processor_used: processor_used,
        processed_at: payload['requestedAt']
      )
    end
  end

  def handle_failure(job, correlation_id)
    @redis.rpush('payment_queue', job)
  end
end

Async do
  internet = Async::HTTP::Internet.new
  worker = PaymentWorker.new(REDIS, internet)
  worker.run
ensure
  internet&.close
end
