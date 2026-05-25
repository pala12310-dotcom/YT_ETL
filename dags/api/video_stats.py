import requests
import requests_cache
import json # for the json.dumps

# import os (já não é preciso)
# from dotenv import load_dotenv (já não é preciso)
# load_dotenv("./.env") (já não é preciso)

from datetime import date
from airflow.decorators import task
from airflow.models import Variable

# YOUTUBE_ID = "0e3GPea1Tyg"
# API_CALL = "statistics"
# API_KEY = os.getenv("API_KEY") (já não é preciso)
# CHANNEL_HANDLE = "MrBeast" (já não é preciso)
API_KEY = Variable.get("API_KEY")
CHANNEL_HANDLE = Variable.get("CHANNEL_HANDLE")
maxResults = 50

@task
def get_playlist_id():
    url = f"https://youtube.googleapis.com/youtube/v3/channels?part=contentDetails&forHandle={CHANNEL_HANDLE}&key={API_KEY}"
    requests_cache.install_cache("youtube_cache")

    try:
        response = requests.get(url, verify=False)
        print(f"{response.raise_for_status()}\nStatus code: {response.status_code}\nCached?: {response.from_cache}")

        data = response.json()
        print(json.dumps(data, indent=4))

        channel_items = data["items"][0]
        channel_playlistId = channel_items["contentDetails"]["relatedPlaylists"]["uploads"]

        print(channel_playlistId)

        return channel_playlistId
    
    except requests.exceptions.RequestException as e:
        raise e

@task
def get_video_ids(playlistId):
    video_ids = []

    pageToken = None

    base_url = f"https://youtube.googleapis.com/youtube/v3/playlistItems?part=contentDetails&maxResults={maxResults}&playlistId={playlistId}&key={API_KEY}"

    try:
        while True:
            url = base_url

            if pageToken:
                url += f"&pageToken={pageToken}"

            requests_cache.install_cache("youtube_cache_v2")
            response = requests.get(url, verify=False)
            print(f"{response.raise_for_status()}\nStatus code: {response.status_code}\nCached?: {response.from_cache}")
            data = response.json()

            for item in data.get("items", []):
                video_id = item["contentDetails"]["videoId"]
                video_ids.append(video_id)
            
            pageToken = data.get("nextPageToken")

            if not pageToken:
                break
        
        print(video_ids)
        return video_ids
    
    except requests.exceptions.RequestException as e:
        raise e

@task
def extract_video_data(video_ids):

    extracted_data = []

    def batch_list(video_id_lst, batch_size):
        for video_id in range(0, len(video_id_lst), batch_size):
            yield video_id_lst[video_id: video_id + batch_size]

    try:
        for batch in batch_list(video_ids, maxResults):
            video_ids_str = ",".join(batch)

            url = f"https://youtube.googleapis.com/youtube/v3/videos?part=contentDetails&part=snippet&part=statistics&id={video_ids_str}&key={API_KEY}"

            requests_cache.install_cache("youtube_cache_v3")
            response = requests.get(url, verify=False)
            print(f"{response.raise_for_status()}\nStatus code: {response.status_code}\nCached?: {response.from_cache}")
            data = response.json()

            for item in data.get("items", []):
                video_id = item["id"]
                snippet = item["snippet"]
                contentDetails = item["contentDetails"]
                statistics = item["statistics"]

                video_data = {
                    "video_id": video_id,
                    "title": snippet["title"],
                    "publishedAt": snippet["publishedAt"],
                    "duration": contentDetails["duration"],
                    "viewCount": statistics.get("viewCount", None),
                    "likeCount": statistics.get("likeCount", None),
                    "commentCount": statistics.get("commentCount", None),
                }

            extracted_data.append(video_data)
        
        print(extracted_data)
        return extracted_data

    except requests.exceptions.RequestException as e:
        raise e

@task
def save_to_json(extracted_data):
    file_path = f"./data/YT_data_{date.today()}.json"

    with open(file_path, "w", encoding="utf-8") as json_outfile:
        json.dump(extracted_data, json_outfile, indent=4, ensure_ascii=False)
    
    print("Finished writting json file into data folder")

if __name__ == "__main__":
    playlistId = get_playlist_id()
    video_ids = get_video_ids(playlistId)
    video_data = extract_video_data(video_ids)
    save_to_json(video_data)
