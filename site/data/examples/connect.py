import os
import citadeldb

db = citadeldb.connect(
    "guides.cdl",
    key=os.environ["CITADEL_KEY"],
    region_keys=True,
)
guides = db.query(
    "SELECT title FROM guides"
)
print(guides.to_dicts())
