require_relative 'config/initializers/connections'

begin
  unless DB.table_exists?(:payments)
    DB.create_table :payments do
      primary_key :id
      Decimal :amount, null: false
      String :correlation_id, unique: true, null: false
      String :processor_used
      DateTime :created_at, default: Sequel::CURRENT_TIMESTAMP
      DateTime :processed_at, default: Sequel::CURRENT_TIMESTAMP
      index :created_at
      index [:processor_used, :created_at]
    end
    puts 'Payments table created successfully.'
  end
rescue Sequel::DatabaseError => e
  puts "Database error during table check/creation: #{e.message}"
rescue StandardError => e
  puts "Unexpected error: #{e.class} - #{e.message}"
  puts e.backtrace.join("\n")
end

class Payment < Sequel::Model(:payments)
end
