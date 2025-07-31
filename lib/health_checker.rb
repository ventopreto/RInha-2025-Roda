require 'async/task'
require 'async/barrier'
require 'json'

class HealthChecker
  HEALTH_CHECK_INTERVAL = 5 # seconds

  def initialize(internet_client, processors)
    @internet = internet_client
    @processors = processors
    @health_status = {}
    @processors.each_key { |name| @health_status[name] = :unknown }
    LOG.info("HealthChecker initialized with processors: #{@processors.keys.join(', ')}")
  end

  def start
    LOG.info('Performing initial health check...')
    check_all_processors_health.wait
    LOG.info("Initial health check complete: #{@health_status}")

    Async::Task.current.async do
      loop do
        Async::Task.current.sleep(HEALTH_CHECK_INTERVAL)
        LOG.info('Performing periodic health check...')
        check_all_processors_health.wait
        LOG.info("Periodic health check complete: #{@health_status}")
      end
    end
  end

  def healthy_processors
    @health_status.select { |_name, status| status == :healthy }.keys.sort_by do |name|
      name == :default ? 0 : 1
    end
  end

  private

  def check_all_processors_health
    barrier = Async::Barrier.new
    @processors.each do |name, url|
      barrier.async do
        check_processor_health(name, url)
      end
    end
    barrier
  end

  def check_processor_health(name, base_url)
    response = nil
    begin
      response = @internet.get("#{base_url}/payments/service-health")

      if response.success?
        body = JSON.parse(response.read)
        @health_status[name] = body['failing'] ? :unhealthy : :healthy
      else
        LOG.warn("Health check for '#{name}' returned non-success status: #{response.status}")
        @health_status[name] = :unhealthy
      end
    rescue StandardError => e
      LOG.error("Health check for '#{name}' failed with error: #{e.message}")
      @health_status[name] = :unhealthy
    ensure
      response&.close
    end
  end
end
