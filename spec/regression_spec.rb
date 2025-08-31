require 'active_record'
require 'pg'
require 'pg_versions'

using PgVersions

RSpec.describe PgVersions do

	before(:example) do
		$connection = PG.connect(dbname: 'test', user: 'test', password: 'test', host: '127.0.0.1', port: 5432)
		$connection2 = PG.connect(dbname: 'test', user: 'test', password: 'test', host: '127.0.0.1', port: 5432)
		PgVersions::drop_table($connection)
		PgVersions::create_table($connection)
	end


	it "doesn't crash when asked to bump duplicate channels" do
		bumped = PgVersions.bump($connection2, "xxx", "xxx")
		expect(bumped.size).to eq 1
	end

	it "doesn't crash when asked to read duplicate channels, when they aren't yet in the table (implicit bump)" do
		bumped = PgVersions.read($connection2, "yyy", "yyy")
		expect(bumped.size).to eq 1
	end

end
