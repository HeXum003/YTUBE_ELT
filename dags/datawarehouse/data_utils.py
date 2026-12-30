from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import RealDictCursor

table ="yt_api"

def get_conn_cursor():
    hook = PostgresHook(postgres_conn_id="postgres_db_yt_elt", database="elt_db")
    conn = hook.get_conn()
    cur = conn.cursor(cursor_factory=RealDictCursor) #e.g = curr.execute=("select * from table")
    return conn, cur

def close_conn_cursor(conn, cur):
    cur.close()
    conn.close()

def create_schema(schema):
    conn, cur = get_conn_cursor()
    cur.execute(f"CREATE SCHEMA IF NOT EXISTS {schema};")
    conn.commit()
    close_conn_cursor(conn, cur)

def create_table(schema):
    conn, cur = get_conn_cursor()

    if schema == 'staging':
        table_sql=f"""
        CREATE TABLE IF NOT EXISTS {schema}.{table}(
             "Video_ID" VARCHAR(11) PRIMARY KEY NOT NULL,
             "Video_Title" TEXT NOT NULL,
             "View_Count" INT,
             "Like_Count" INT,
             "Dislike_Count" INT,
             "Comment_Count" INT,
             "Upload_Date" DATE,
             "Duration" INT,
             "Channel" TEXT NOT NULL
        );
        """
    else:
        table_sql=f"""
        CREATE TABLE IF NOT EXISTS {schema}.{table}(
             "Video_ID" VARCHAR(11) PRIMARY KEY NOT NULL,
             "Video_Title" TEXT NOT NULL,
             "Video_Type" VARCHAR(10) NOT NULL,
             "View_Count" INT,
             "Like_Count" INT,
             "Dislike_Count" INT,
             "Comment_Count" INT,
             "Upload_Date" DATE,
             "Duration" INT,
             "Channel" TEXT NOT NULL
        );
        """

    cur.execute(table_sql)
    # if schema == "staging":
    #     columns = {
    #         row["column_name"]
    #         for row in cur.execute(
    #             "SELECT column_name FROM information_schema.columns "
    #             "WHERE table_schema = %s AND table_name = %s",
    #             (schema, table),
    #         ) or cur.fetchall()
    #     }
    #     for old_name, new_name in (
    #         ("video_id", "Video_ID"),
    #         ("video_title", "Video_Title"),
    #         ("view_count", "View_Count"),
    #         ("like_count", "Like_Count"),
    #         ("dislike_count", "Dislike_Count"),
    #         ("comment_count", "Comment_Count"),
    #         ("upload_date", "Upload_Date"),
    #         ("duration", "Duration"),
    #         ("channel", "Channel"),
    #     ):
    #         if old_name in columns and new_name not in columns:
    #             cur.execute(
    #                 f'ALTER TABLE staging.{table} RENAME COLUMN "{old_name}" TO "{new_name}"'
    #             )
    #             columns.remove(old_name)
    #             columns.add(new_name)
    conn.commit()
    close_conn_cursor(conn, cur)

def get_video_ids(cur, schema):
    # if schema == "staging":
    #     cur.execute(f'SELECT "Video_ID" FROM {schema}.{table}')
    # else:
    cur.execute(f'SELECT "Video_ID" FROM {schema}.{table}')
    ids = cur.fetchall()

    video_ids = [row["Video_ID"] for row in ids]
    return video_ids
