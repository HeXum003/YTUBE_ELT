import logging

logger = logging.getLogger("airflow.task")
TABLE_NAME = "yt_api"


def insert_rows(cur, conn, schema, row_data):
    try:
        if schema == "staging":
            cur.execute(
                f'''
                INSERT INTO "staging"."{TABLE_NAME}" (
                    "Video_ID", "Video_Title", "View_Count", "Like_Count",
                    "Dislike_Count", "Comment_Count", "Upload_Date", "Duration", "Channel"
                ) VALUES (
                    %(video_id)s, %(title)s, %(view_count)s, %(like_count)s,
                    %(dislike_count)s, %(comment_count)s, %(upload_date)s,
                    %(duration)s, %(channel)s
                )
                ON CONFLICT ("Video_ID") DO UPDATE SET
                    "Video_Title" = EXCLUDED."Video_Title",
                    "View_Count" = EXCLUDED."View_Count",
                    "Like_Count" = EXCLUDED."Like_Count",
                    "Dislike_Count" = EXCLUDED."Dislike_Count",
                    "Comment_Count" = EXCLUDED."Comment_Count",
                    "Upload_Date" = EXCLUDED."Upload_Date",
                    "Duration" = EXCLUDED."Duration",
                    "Channel" = EXCLUDED."Channel"
                ''',
                row_data,
            )
            video_id = row_data["video_id"]
        elif schema == "core":
            cur.execute(
                f'''
                INSERT INTO "core"."{TABLE_NAME}" (
                    "Video_ID", "Video_Title", "Video_Type", "View_Count", "Like_Count",
                    "Dislike_Count", "Comment_Count", "Upload_Date", "Duration", "Channel"
                ) VALUES (
                    %(Video_ID)s, %(Video_Title)s, %(Video_Type)s, %(View_Count)s,
                    %(Like_Count)s, %(Dislike_Count)s, %(Comment_Count)s,
                    %(Upload_Date)s, %(Duration)s, %(Channel)s
                )
                ON CONFLICT ("Video_ID") DO UPDATE SET
                    "Video_Title" = EXCLUDED."Video_Title",
                    "Video_Type" = EXCLUDED."Video_Type",
                    "View_Count" = EXCLUDED."View_Count",
                    "Like_Count" = EXCLUDED."Like_Count",
                    "Dislike_Count" = EXCLUDED."Dislike_Count",
                    "Comment_Count" = EXCLUDED."Comment_Count",
                    "Upload_Date" = EXCLUDED."Upload_Date",
                    "Duration" = EXCLUDED."Duration",
                    "Channel" = EXCLUDED."Channel"
                ''',
                row_data,
            )
            video_id = row_data["Video_ID"]
        else:
            raise ValueError(f"Unsupported schema: {schema}")

        conn.commit()
        logger.info("Inserted or updated row for video_id: %s", video_id)
    except Exception:
        conn.rollback()
        logger.exception("Error inserting row into %s.%s", schema, TABLE_NAME)
        raise


def update_rows(cur, conn, schema, row_data):
    try:
        if schema == "staging":
            video_id = row_data["video_id"]
            cur.execute(
                f'''
                UPDATE "staging"."{TABLE_NAME}"
                SET "Video_Title" = %(title)s,
                    "View_Count" = %(view_count)s,
                    "Like_Count" = %(like_count)s,
                    "Dislike_Count" = %(dislike_count)s,
                    "Comment_Count" = %(comment_count)s,
                    "Upload_Date" = %(upload_date)s,
                    "Duration" = %(duration)s,
                    "Channel" = %(channel)s
                WHERE "Video_ID" = %(video_id)s
                ''',
                row_data,
            )
        elif schema == "core":
            video_id = row_data["Video_ID"]
            cur.execute(
                f'''
                UPDATE "core"."{TABLE_NAME}"
                SET "Video_Title" = %(Video_Title)s,
                    "Video_Type" = %(Video_Type)s,
                    "View_Count" = %(View_Count)s,
                    "Like_Count" = %(Like_Count)s,
                    "Dislike_Count" = %(Dislike_Count)s,
                    "Comment_Count" = %(Comment_Count)s,
                    "Upload_Date" = %(Upload_Date)s,
                    "Duration" = %(Duration)s,
                    "Channel" = %(Channel)s
                WHERE "Video_ID" = %(Video_ID)s
                ''',
                row_data,
            )
        else:
            raise ValueError(f"Unsupported schema: {schema}")

        conn.commit()
        logger.info("Updated row for video_id: %s", video_id)
    except Exception:
        conn.rollback()
        logger.exception("Error updating row in %s.%s", schema, TABLE_NAME)
        raise


def delete_rows(cur, conn, schema, ids_to_delete):
    if schema not in ("staging", "core"):
        raise ValueError(f"Unsupported schema: {schema}")
    try:
        cur.execute(
            f'DELETE FROM "{schema}"."{TABLE_NAME}" WHERE "Video_ID" = ANY(%s)',
            (list(ids_to_delete),),
        )
        conn.commit()
        logger.info("Deleted rows for video_ids: %s", list(ids_to_delete))
    except Exception:
        conn.rollback()
        logger.exception("Error deleting rows from %s.%s", schema, TABLE_NAME)
        raise
