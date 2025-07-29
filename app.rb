require "roda"
require "sequel"
require "async/redis"
require "json"
require "securerandom"

DB = Sequel.connect(ENV.fetch("DATABASE_URL"))
REDIS_URL = ENV.fetch("REDIS_URL")

class App < Roda
  plugin :json
  plugin :json_parser

  route do |r|
    r.root do
      { message: "rumo ao async" }
    end

    r.post "payments" do
      payment_data = r.params

      unless payment_data['amount']
        response.status = 422
        next { error: "Invalid input: 'amount' is required" }
      end

      payment_data['correlation_id'] ||= SecureRandom.uuid
      correlation_id = payment_data['correlation_id']

      endpoint = Async::Redis::Endpoint.parse(REDIS_URL)
      redis = Async::Redis::Client.new(endpoint)
      is_unique = redis.setnx("correlationId:#{correlation_id}", "1")
      redis.expire("correlationId:#{correlation_id}", 60)
      redis.close

      unless is_unique
        response.status = 409
        next { error: "Duplicate correlation_id" }
      end

      Async do
        endpoint_async = Async::Redis::Endpoint.parse(REDIS_URL)
        redis_async = Async::Redis::Client.new(endpoint_async)
        redis_async.lpush("payment_queue", { correlationId: correlation_id, amount: payment_data['amount']}.to_json)
        redis_async.close
      end

      response.status = 202
      { status: "accepted", correlation_id: correlation_id }
    end
  end
end