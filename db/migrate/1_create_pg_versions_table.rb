class CreatePgVersionsTable < ActiveRecord::Migration[7.0]

        def up
                PgVersions.create_table
        end

        def down
                PgVersions.drop_table
        end

end
