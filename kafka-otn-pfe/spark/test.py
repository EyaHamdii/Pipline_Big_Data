""""
from pymongo import MongoClient
c = MongoClient('mongodb://localhost:27017')
col = c['otn_kpi']['kpi_clean']
print('Total documents:', col.count_documents({}))
print('Sample:', col.find_one({'Cell_Name': {'$exists': True}}, {'_id': 0, 'Time': 1, 'Cell_Name': 1, 'FT_NSA_DRB_Drop_Rate': 1}))
c.close()
"""
"""
from pymongo import MongoClient
c = MongoClient('mongodb://localhost:27017')
c['otn_kpi']['kpi_clean'].drop()
print('Done. Count:', c['otn_kpi']['kpi_clean'].count_documents({}))
c.close()
"""
"""
from pymongo import MongoClient
c = MongoClient("mongodb://localhost:27017")
print(c["otn_kpi"]["kpi_clean"].count_documents({}))
"""
"""
from pymongo import MongoClient
c = MongoClient('mongodb://localhost:27017')
c['otn_kpi']['kpi_clean'].drop()
print('Collection dropped')
c.close()
"""
"""
from pymongo import MongoClient
c = MongoClient('mongodb://localhost:27017')
col = c['otn_kpi']['kpi_clean']
print("Count:", col.count_documents({}))
doc = col.find_one()
# Show only non-nan values
if doc:
    real = {k: v for k, v in doc.items() if v is not None and str(v) != 'nan'}
    print("Real values:", real)
c.close()
"""
