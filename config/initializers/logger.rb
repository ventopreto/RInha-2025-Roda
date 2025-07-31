require 'logger'
require 'fileutils'

log_dir = File.expand_path('../../../logs', __FILE__)
FileUtils.mkdir_p(log_dir) unless Dir.exist?(log_dir)

LOG = Logger.new(File.join(log_dir, 'worker.log'))
LOG.level = Logger::INFO

# Add a formatter to include timestamp and severity
LOG.formatter = proc do |severity, datetime, _progname, msg|
  "#{datetime.strftime('%Y-%m-%d %H:%M:%S')} [#{severity}] -- #{msg}\n"
end

