require "sequel"

DB = Sequel.connect(ENV.fetch("DATABASE_URL"))

begin
  unless DB.table_exists?(:payments)
    DB.create_table :payments do
      primary_key :id
      Decimal :amount, null: false
      String :correlation_id, unique: true, null: false
      String :status, null: false
      String :processor_used
      DateTime :created_at, default: Sequel::CURRENT_TIMESTAMP
      DateTime :processed_at, default: Sequel::CURRENT_TIMESTAMP
    end
  end
  puts "Payment saved successfully."
rescue Sequel::UniqueConstraintViolation => e
  puts "Duplicate correlation_id: #{e.message}"
rescue Sequel::DatabaseError => e
  puts "Database error when saving payment: #{e.message}"
rescue => e
  puts "Unexpected error: #{e.class} - #{e.message}"
  puts e.backtrace.join("\n")
end

class Payment < Sequel::Model(:payments)
end
