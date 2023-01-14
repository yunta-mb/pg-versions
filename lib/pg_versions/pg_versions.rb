# Operations on versions:
# 1. bump - increase or assert version. ensures new version is unique and higher than any previous version, even if table entry existed before and got removed
# 2. read - always returns a version, even if table entry is missing
# 3. remove (clean) - for periodic pruning of old entries
#
# A "version" (and database schema) contains both: timestamp and a counter (smallint).
#
# We need the timestamp because entries may vanish from the table (either the table is unlogged and a crash occured, or entries were removed for periodic cleanup).
# If an entry has vanished, and bump or read wants to generate a new version, they have to ensure that the new version is higher than any version the key may have had before.
# Using current timestamp of microsecond precision gives near-certainty of having unique first component of the version.
# There remains a theoretical risk that a timestamp was placed in the table, then got deleted (periodic cleanup), and then bump or read generated identical timestamp.
# All those actions would have to happen in the same microsecond, which, having accurate time source, is likely impossible with postgres (yet!).
# To eliminate the risk, delete operation on the table should be followed by at least one microsecond of sleep (or longer if time source is of lower precission), while holding an exclusive lock on the table.
# Bumps and reads always acquire shared lock on the table before reading the timestamp, to ensure that no delete operation gets executed between timestamp generation and version bump.
# Also, if using unlogged table, administrator should ensure that new database instance will not restart, recover, and resume servicing requests faster than one microsecond after the crash XD
#
# Besides the timestamp, we also need the counter. Counter helps solving two scenarios:
# 1) Hypothetical: Two transactions read out the timestamp at the same microsecond. Without the counter the versions asserted by both of those transactions would be identical.
# 2) Practical: Timestamp read-out and row-update are separate operations. It's possible that entire other bump fits between them, leading to assertion of lower version by the transaction which started first and ended last.
# With the counter, bump operation can detect that its timestamp is older than the one already present in the row, and bump the counter instead, leaving newer timestamp in place.
# TODO: think if early row lock wouldn't be better
#
# Read of non-existent row should trigger a bump and reread. Otherwise following scenario may happen:
# Empty table. Bump starts, gets timestamp, loses cpu. Reader reads, gets nothing, reports (current) timestamp higher than the one acquired by bump. Bump commits. Subsequent read reports older timestamp than previous read (loss of monotonicity).
#


require 'set'

#TODO: prepared statements?

module PgVersions


	class InvalidParameters < StandardError; end

	def self.timestamp_to_integers(input)
		"to_char(%s, 'YYYYMMDD')::integer || ',' || to_char(%s, 'HH24MISS')::integer || ',' || to_char(%s, 'US')::integer"%[input, input, input]
	end


	def self.with_connection(pg_connection, reset: false, &block)
		if pg_connection.kind_of? PG::Connection
			if reset
				pg_connection.sync_reset
				pg_connection.exec("select;")
			end
			block.call(pg_connection)
		elsif pg_connection.respond_to? :call
			pg_connection.call(reset, &block)
		elsif pg_connection.nil? and defined? ActiveRecord
			ActiveRecord::Base.connection_pool.with_connection { |ar_connection|
				block.call(ar_connection.instance_variable_get(:@connection))
			}
		else
			raise InvalidParameters, "Missing connection. Either pass pg connection object or import ActiveRecord."
		end
	end	


	def self.string_to_version(version_str) 
		version_str.split(",").map { |str| Integer(str) }
	end


	def self.create_table(connection=nil)
		PgVersions.with_connection(connection) { |pg_connection|
			open(File.dirname(__FILE__)+"/../../create-table.sql") { |sql_file|
				pg_connection.exec sql_file.read
			}
		}
	end

	def self.drop_table(connection=nil)
		PgVersions.with_connection(connection) { |pg_connection|
			open(File.dirname(__FILE__)+"/../../drop-table.sql") { |sql_file|
				pg_connection.exec sql_file.read
			}
		}
	end
	
	#TODO: ensure this is called only once per transaction, or that all bumps occur in the same order in all transactions, to avoid deadlocks
	def self.bump(*channels, connection: nil)
		#TODO: pg_connection.exec returned nil once during testing.
		PgVersions.with_connection(connection) { |pg_connection|
			channels = [channels].flatten.sort
			return {} if channels.size == 0
			quoted_channels = channels.map.with_index { |channel, i| "(#{i},'#{pg_connection.escape_string(channel)}')" }.join(", ")
			# table-wide share lock is there to mutually exclude table cleaner
			# clock_timestamp() - this has to be a timestamp after table lock got acquired
			pg_connection.exec("
				LOCK TABLE pg_versions IN ACCESS SHARE MODE;
				WITH 
					to_bump(i, channel) AS (VALUES #{quoted_channels})
					, current_instant(ts) AS (VALUES (clock_timestamp()))
					, updated AS (
							INSERT INTO pg_versions(channel, instant, counter)
							SELECT to_bump.channel, (SELECT ts FROM current_instant), 0 FROM to_bump
							ON CONFLICT (channel) DO UPDATE SET
								instant = GREATEST(pg_versions.instant, EXCLUDED.instant),
								counter = CASE WHEN pg_versions.instant < EXCLUDED.instant THEN 0 ELSE pg_versions.counter + 1 END
							RETURNING channel, instant, pg_versions.counter
							)
				SELECT DISTINCT
					i
					, #{timestamp_to_integers('updated.instant')} || ',' || updated.counter::text AS version
					, pg_notify(updated.channel::text, #{timestamp_to_integers('updated.instant')} || ',' || updated.counter::text)::text
				FROM
					to_bump
					JOIN updated ON to_bump.channel = updated.channel;
			") { |result| 
				result.map { |row| [channels[Integer(row["i"])], string_to_version(row["version"])] }.to_h
			}
		}
	end


	def self.read(*channels, connection: nil)
		PgVersions.with_connection(connection) { |pg_connection|
			channels = [channels].flatten.sort
			return {} if channels.size == 0
			versions = {}
			quoted_channels = channels.map.with_index { |channel, i| "(#{i},'#{pg_connection.escape_string(channel)}')" }.join(", ")
			not_found_channels = pg_connection.exec("
				LOCK TABLE pg_versions IN ACCESS SHARE MODE;
				WITH
					channels(i, channel) AS (VALUES #{quoted_channels})
				SELECT
					i
					, #{timestamp_to_integers('instant')} || ',' || counter AS version
				FROM
					channels
					JOIN pg_versions ON pg_versions.channel = channels.channel
				ORDER BY
					i DESC;
			") { |result|
				result.each { |row|
					versions[channels.delete_at(Integer(row["i"]))] = string_to_version(row["version"])
				}
			}
			#TODO: bump in the same query instead of calling bump
			versions.merge!(self.bump(channels, connection: pg_connection))  if channels.size > 0
			versions
		}
	end


	class Notification
		attr_reader :changed_versions, :changed, :all_versions, :versions
		def initialize(changed_versions, all_versions)
			@changed_versions, @all_versions = changed_versions, all_versions
			@changed, @versions = changed_versions, all_versions
		end
	end



	class ConnectionThread

		class Closing < StandardError
			attr_reader :retpipe
			def initialize(retpipe)
				@retpipe = retpipe
			end
		end


		attr_reader :status

		def initialize(connection)
			retry_on_exceptions = [ PG::ConnectionBad, PG::UnableToSend ]
			retry_on_exceptions << ActiveRecord::ConnectionNotEstablished  if defined? ActiveRecord

			@subscribers = Hash.new { |h,k| h[k] = Set.new }
			@status = :disconnected

			@thread_requests_mutex = Mutex.new
			@thread_requests = []
			thread_requests_notify_r, @thread_requests_notify_w = IO.pipe

			@thread = Thread.new {
				reset_connection = false
				retry_delay = 0
				begin
					PgVersions.with_connection(connection, reset: reset_connection) do |pg_connection|
						
						@status = :connected
						retry_delay = 0

						@subscribers.each_key { |channel|
							listen(pg_connection, channel)
						}
						read(pg_connection, @subscribers.keys).each_pair { |channel, version|
							@subscribers[channel].each { |subscriber|
								subscriber.notify({ channel => version })
							}
						}

						loop {
							@thread_requests_mutex.synchronize { 
								@thread_requests.each { |function, retpipe, params|
									raise Closing, retpipe  if function == :stop
									retpipe << send(function, pg_connection, *params)
								}
								@thread_requests.clear
							}

							while notification = pg_connection.notifies
								channel, payload = notification[:relname], notification[:extra]
								@subscribers[channel].each { |subscriber|
									subscriber.notify({ channel => PgVersions.string_to_version(payload) })
								}
							end

							#TODO: handle errors
							reads,_writes,_errors = IO::select([pg_connection.socket_io, thread_requests_notify_r])
							
							if reads.include?(pg_connection.socket_io)
								pg_connection.consume_input
							end

							if reads.include?(thread_requests_notify_r)
								thread_requests_notify_r.read(1)
							end
						}
					rescue Closing => e
						e.retpipe << true
					end
				rescue *retry_on_exceptions => e
					reset_connection = true
					@status = :disconnected
					$stderr.puts "Pg connection failed. Retrying in #{retry_delay/1000.0}s."
					sleep retry_delay/1000.0
					retry_delay = { 0=>100, 100=>1000, 1000=>2000, 2000=>2000 }[retry_delay]
					retry
				end
			} 
			@thread.abort_on_exception = true
		end

		private def listen(pg_connection, channel)
			pg_connection.exec("LISTEN #{PG::Connection.quote_ident(channel)}")
		end

		private def unlisten(pg_connection, channel)
			pg_connection.exec("UNLISTEN #{PG::Connection.quote_ident(channel)}")
		end

		private def subscribe(pg_connection, subscriber, channels)
			channels.each { |channel|
				@subscribers[channel] << subscriber
				listen(pg_connection, channel)  if @subscribers[channel].size == 1
			}
			subscriber.notify(PgVersions.read(channels, connection: pg_connection))
			true
		end
		
		private def unsubscribe(pg_connection, subscriber, channels)
			channels.each { |channel|
				@subscribers[channel].delete(subscriber)
				if @subscribers[channel].size == 0
					unlisten(pg_connection, channel)
					@subscribers.delete(channel)
				end
			}
			true
		end

		private def read(pg_connection, channels)
			PgVersions.read(channels, connection: pg_connection)
		end

		private def bump(pg_connection, channels)
			PgVersions.bump(channels, connection: pg_connection)
		end

		def request(function, *params)
			request_nonblock(function, *params).pop
		end

		def request_nonblock(function, *params)
			retpipe = Queue.new
			@thread_requests_mutex.synchronize {
				@thread_requests.push [function, retpipe, params]
			}
			@thread_requests_notify_w.write('!')
			retpipe
		end
		
	end

	class Connection
		
		def initialize(connection=nil)
			@connection_thread = ConnectionThread.new(connection)
		end

		def close()
			@connection_thread.request(:stop)
		end

		def bump(*channels)
			@connection_thread.request(:bump, channels)
		end


		def read(*channels)
			@connection_thread.request(:read, channels)
		end


		def subscribe(*channels, known: {}, batch_delay: 0.01)
			subscription = Subscription.new(@connection_thread, batch_delay)
			subscription.subscribe([channels].flatten, known: known)
			if block_given?
				Thread.handle_interrupt(Object => :never) {
					begin
						Thread.handle_interrupt(Object => :immediate) {
							yield subscription
						}
					ensure
						subscription.drop
					end
				}
			else
				subscription
			end
		end


		class Subscription

			def initialize(connection_thread, batch_delay)
				@connection_thread = connection_thread
				@batch_delay = batch_delay
				@notifications = Queue.new
				@already_known_versions = Hash.new { |h,k| h[k] = [] }
				@channels = Hash.new(0)
			end
			

			def subscribe(channels, known: {})
				update_already_known_versions(known)
				channels = [channels].flatten
				channels.select! { |channel|
					(@channels[channel] += 1) == 1
				}
				if channels.size > 0
					@connection_thread.request(:subscribe, self, channels)
				end
			end
			

			def unsubscribe(*channels)
				channels = [channels].flatten
				channels.select! { |channel|
					@channels[channel] -= 1
					raise "Trying to unsubscribe from channel (%p) more times than it was subscribed to"%[channel]  if @channels[channel] < 0
					@channels.delete(channel)  if @channels[channel] == 0
					not @channels.has_key?(channel)
				}
				@connection_thread.request(:unsubscribe, self, channels)
			end


			def read(*channels, notify: false)
				channels = @channels.keys  if channels.size == 0
				versions = @connection_thread.request(:read, channels)
				update_already_known_versions(versions)  if not notify
				versions
			end


			def bump(*channels, notify: false)
				channels = @channels.keys  if channels.size == 0
				versions = @connection_thread.request(:bump, channels)
				update_already_known_versions(versions)  if not notify
				versions
			end


			#TODO: make this resume-able after forced exception
			def wait(new_already_known_versions = {}, batch_delay: nil)
				batch_delay = @batch_delay  if batch_delay.nil?
				update_already_known_versions(new_already_known_versions)
				loop {
					events = [@notifications.shift]
					sleep batch_delay  if batch_delay
					events << @notifications.shift  while not @notifications.empty?
					changed_versions = {}
					events.each { |versions|
						return nil  if not versions #termination
						versions.each { |channel, version|
							if (@already_known_versions[channel] <=> version) == -1
								@already_known_versions[channel] = version
								changed_versions[channel] = version
							end
						}
					}
					if changed_versions.size > 0
						return Notification.new(changed_versions, @already_known_versions.dup)
					end
				}
			end


			def each(new_already_known_versions = {}, batch_delay: nil)
				update_already_known_versions(new_already_known_versions)
				while notification = wait(batch_delay: batch_delay)
					yield notification
				end
			end


			def notify(versions)
				@notifications << versions
			end


			def drop
				@notifications << nil
				@connection_thread.request_nonblock(:unsubscribe, self, @channels.keys)
				#TODO: what to do if this object gets used after drop?
			end


			def update_already_known_versions(new_already_known_versions)
				new_already_known_versions.each { |channel, version|
					@already_known_versions[channel] = version  if (version <=> @already_known_versions[channel]) == 1
				}
			end

		end

	end

end
