from datawarehouse.data_utils import (
    get_conn_cursor,
    close_conn_cursor,
    create_schema,
    create_table,
    get_video_ids,
)
from datawarehouse.data_loading import *
from datawarehouse.data_modification import *
from datawarehouse.data_transformation import *

import logging
from airflow.decorators import task

logger = logging.getLogger("airflow.task")
table = 'yt_api'

@task
def staging_table():
    schema = 'staging'
    conn,cur = None, None

    try:
        conn, cur = get_conn_cursor()
        YT_data = load_data() # Json Location Data Loading
        create_schema(schema)
        create_table(schema)

        table_ids = get_video_ids(cur, schema)

        for row in YT_data:
            if len(table_ids) == 0:
                insert_rows(cur, conn, schema, row)
            else:
                if row["video_id"] in table_ids:
                    update_rows(cur, conn, schema, row)
                else:
                    insert_rows(cur, conn, schema, row)

        ids_in_json = {row["video_id"] for row in YT_data}

        ids_to_delete = set(table_ids) - ids_in_json
        
        if ids_to_delete:
            delete_rows(cur, conn, schema, ids_to_delete)
            logger.info(f"{schema} table rows deletion completed")

        logger.info(f"{schema} table update completed")

    except Exception as e:
        logger.error(f"An Error Occurred during the update of {schema} Table: {e}")
        raise e

    finally:
        if conn and cur:
            close_conn_cursor(conn,cur)

@task
def core_table():
    schema = 'core'
    conn,cur = None, None

    try:
        conn, cur = get_conn_cursor()
        create_schema(schema)
        create_table(schema)
        
        table_ids = get_video_ids(cur, schema)
        curr_video_ids = set()
        cur.execute(
            f'SELECT * FROM "staging"."{table}"'
        )
        row_data = cur.fetchall()

        for row in row_data:
            video_id = row["Video_ID"]
            curr_video_ids.add(video_id)
            transformed_row = transform_data(row)

            if video_id in table_ids:
                update_rows(cur, conn, schema, transformed_row)
            else:
                insert_rows(cur, conn, schema, transformed_row)
        ids_to_delete = set(table_ids) - curr_video_ids

        if ids_to_delete:
            delete_rows(cur, conn, schema, ids_to_delete)
            logger.info(f"{schema} table rows deletion completed")

        logger.info(f"{schema} table update completed")

    except Exception:
        logger.exception("Failed to update %s table", schema)
        raise

    finally:
        if conn and cur:
            close_conn_cursor(conn, cur)


                
