require 'roda'
require 'json'
require 'securerandom'
require_relative 'config/initializers/connections'
require_relative 'db'
require_relative 'config/initializers/oj'

class App < Roda
  plugin :json
  plugin :json_parser

  route do |r|
    r.root do
      { message: 'rumo ao async' }
    end

    r.get 'healthz' do
      begin
        db_status = DB.test_connection
        redis_status = REDIS.ping == "PONG"

        if db_status && redis_status
          response.status = 200
          { status: 'ok', dependencies: { postgres: 'ok', redis: 'ok' } }
        else
          response.status = 503
          { status: 'service unavailable', dependencies: { postgres: db_status, redis: redis_status } }
        end
      rescue => e
        response.status = 503
        { status: 'service unavailable', error: e.message }
      end
    end

    r.post 'payments' do
      validate_payment_payload(r.params)
      correlation_id = SecureRandom.uuid
      enqueue_payment(correlation_id, r.params['amount'])

      response.status = 202
      { status: 'accepted' }
    end

    r.get 'payments-summary' do
      from, to = validate_summary_params(r.params)
      summary_data = fetch_summary_data(from, to)

      response['Content-Type'] = 'application/json'
      format_summary(summary_data).to_json
    end

    r.get 'purge' do
      DB[:payments].delete
      response.status = 202
      { status: 'accepted' }
    end
  end

  private

  def validate_payment_payload(params)
    return if params['amount']

    response.status = 422
    request.halt({ error: "Invalid input: 'amount' is required" }.to_json)
  end

  def enqueue_payment(correlation_id, amount)
    amount_in_cents = (amount.to_f * 100).to_i
    REDIS.lpush('payment_queue', { correlationId: correlation_id, amount: amount_in_cents }.to_json)
  end

  def validate_summary_params(params)
    [params['from'], params['to']]
  end

  def fetch_summary_data(from, to)
    payments = DB[:payments]
    payments = payments.where(created_at: from..to) if from && to

    payments.group_and_count(:processor_used)
            .select_append(Sequel.function(:sum, :amount).as(:total_amount))
            .to_a
  end

  def format_summary(summary_data)
    result = {
      default: { totalRequests: 0, totalAmount: 0 },
      fallback: { totalRequests: 0, totalAmount: 0 }
    }

    summary_data.map do |row|
      key = row[:processor_used].to_sym
      result[key] = {
        totalRequests: row[:count],
        totalAmount: row[:total_amount].to_f / 100.0
      }
    end

    result
  end
end
