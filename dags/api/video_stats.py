import json
import os
import shutil
import tempfile
from contextlib import contextmanager
from datetime import date
from airflow.decorators import dag, task

import pendulum
import yt_dlp


@contextmanager
def youtube_dl():
    # Compose secrets are read-only; let yt-dlp update a temporary copy.
    with tempfile.TemporaryDirectory(prefix="yt-dlp-") as temp_dir:
        cookie_copy = os.path.join(temp_dir, "cookies.txt")
        shutil.copyfile("/run/secrets/cookies", cookie_copy)
        options = {
            "quiet": True,
            "skip_download": True,
            "ignore_no_formats_error": True,
            "cookiefile": cookie_copy,
        }
        with yt_dlp.YoutubeDL(options) as ydl:
            yield ydl
@task
def get_video_id(topic, limit=10):
    """
    Get video IDs from a YouTube search query.

    Args:
        topic (str): The search query.
        limit (int): The maximum number of video IDs to return.
    """
    with youtube_dl() as ydl:
        info_dict = ydl.extract_info(f"ytsearch{limit}:{topic}", download=False, ie_key="YoutubeSearch")
        video_ids = [entry.get('id') for entry in info_dict.get('entries', [])]
        return video_ids
@task    
def get_video_stats(video_ids: list[str]) -> list[dict]:
    """
    Get video statistics from a YouTube video URL.

    Args:
        video_id (str): The ID of the YouTube video."""

    extracted_data = []

    with youtube_dl() as ydl:
        for video_id in video_ids:
            video_url = f"https://www.youtube.com/watch?v={video_id}"

            info_dict = ydl.extract_info(video_url, download=False)
            video_stats = {
                'video_id': video_id,
                'title': info_dict.get('title'),
                'view_count': info_dict.get('view_count'),
                'like_count': info_dict.get('like_count'),
                'dislike_count': info_dict.get('dislike_count'),
                'comment_count': info_dict.get('comment_count'),
                'upload_date': info_dict.get('upload_date'),
                'duration': info_dict.get('duration'),
                'channel': info_dict.get('uploader'),
            }

            extracted_data.append(video_stats)
    return extracted_data
@task
def save_to_json(extracted_data):
    run_timestamp = pendulum.now("Asia/Kolkata").format("YYYY-MM-DD_HH-mm-ss")
    filepath = f"/opt/airflow/data/YT_data{run_timestamp}.json"

    with open(filepath, 'x', encoding='utf-8') as json_file:
        json.dump(extracted_data, json_file, indent=4, ensure_ascii=False)
