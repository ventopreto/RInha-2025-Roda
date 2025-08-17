require 'sequel'
require 'async/redis'

DB = Sequel.connect(ENV.fetch('DATABASE_URL'), max_connections: 15, pool_timeout: 10)
Sequel.extension(:fiber_concurrency)
REDIS_URL = ENV.fetch('REDIS_URL')
REDIS_ENDPOINT = Async::Redis::Endpoint.parse(REDIS_URL)
REDIS = Async::Redis::Client.new(REDIS_ENDPOINT)
