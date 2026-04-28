import couchdb

couch = couchdb.Server("http://admin:admin123@localhost:5984/")

db_name = "forest_data"

if db_name in couch:
    db = couch[db_name]
else:
    db = couch.create(db_name)

data = {
    "sensor": "temperature",
    "value": 35
}

db.save(data)

print("Data stored successfully!")