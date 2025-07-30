require 'roda'
require 'json'
require 'securerandom'
require_relative 'config/initializers/connections'
require_relative 'db'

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
      payment_data = r.params

      unless payment_data['amount']
        response.status = 422
        next { error: "Invalid input: 'amount' is required" }
      end

      payment_data['correlation_id'] ||= SecureRandom.uuid
      correlation_id = payment_data['correlation_id']

      is_unique = REDIS.setnx("correlationId:#{correlation_id}", '1')

      unless is_unique
        response.status = 409
        next { error: 'Duplicate correlation_id' }
      end

      REDIS.expire("correlationId:#{correlation_id}", 60)
      REDIS.lpush('payment_queue', { correlationId: correlation_id, amount: payment_data['amount'] }.to_json)

      response.status = 202
      { status: 'accepted', correlation_id: correlation_id }
    end

    r.get 'payments-summary' do
      from = r.params['from']
      to = r.params['to']

      payments = DB[:payments]
      payments = payments.where(created_at: from..to) if from && to

      summary_data = payments.group_and_count(:processor_used)
                             .select_append(Sequel.function(:sum, :amount).as(:total_amount))
                             .to_a

      result = {
        default: { totalRequests: 0, totalAmount: 0 },
        fallback: { totalRequests: 0, totalAmount: 0 }
      }

      summary_data.each do |row|
        key = row[:processor_used].to_sym
        result[key] = {
          totalRequests: row[:count],
          totalAmount: row[:total_amount].to_f
        }
      end

      response['Content-Type'] = 'application/json'
      result.to_json
    end
  end
end
