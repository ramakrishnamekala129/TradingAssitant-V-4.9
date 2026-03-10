# -*- coding: utf-8 -*-
"""
Created on Sat Jan 25 18:59:44 2025

@author: ramak
"""

from dhanhq import dhanhq


access='eyJ0eXAiOiJKV1QiLCJhbGciOiJIUzUxMiJ9.eyJpc3MiOiJkaGFuIiwicGFydG5lcklkIjoiIiwiZXhwIjoxNzQwMzg2OTQ5LCJ0b2tlbkNvbnN1bWVyVHlwZSI6IlNFTEYiLCJ3ZWJob29rVXJsIjoiIiwiZGhhbkNsaWVudElkIjoiMTEwMDk4MDM1NyJ9.AgoMj2_IigrTzM27UTN89K0LyR4SKuIIGXvQIotY5gPTr3eWo36fduze5H1GwwxGxHRAGKwmy6UaBt-yslnnSg'

dhan = dhanhq("6353854816",access)


'''k=dhan.place_order(security_id= '1333',   #hdfcbank
    exchange_segment= dhan.NSE,
    transaction_type= dhan.BUY,
    quantity=10,
    order_type=dhan.MARKET,
    product_type= dhan.INTRA,
    price=0)
print(k)
'''

import requests

url = "https://api.dhan.co/charts/intraday"

payload = {
"securityId": "13",
"exchangeSegment": "NSE_EQ",
"instrument": "EQUITY"
}


headers = {
    "Content-Type": "application/json",
    "access-token": access
}

response = requests.request("POST", url, json=payload, headers=headers)
import pandas as pd

df=pd.DataFrame((response.json()))
df['start_Time']=pd.to_datetime(df['start_Time'],unit='s')+pd.time
print(df)