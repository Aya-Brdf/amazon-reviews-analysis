db = db.getSiblingDB('amazon_reviews');
db.createCollection('test_predictions');
db.createCollection('streaming_predictions');
db.test_predictions.createIndex({ "ProductId": 1 });
db.test_predictions.createIndex({ "prediction": 1 });
db.streaming_predictions.createIndex({ "product_id": 1 });
print("MongoDB initialized");