from pymongo import MongoClient

import os
from dotenv import load_dotenv

load_dotenv()

mongo_url = f"mongodb://{os.getenv('BIGDATA_MONGO_HOST')}:{os.getenv('BIGDATA_MONGO_PORT')}/"
mongo_db = os.getenv('BIGDATA_MONGO_DBNAME')

client = MongoClient(mongo_url)
db = client[mongo_db]

for collection in db.list_collection_names():
    db[collection].delete_many({})