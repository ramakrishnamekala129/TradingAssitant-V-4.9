# -*- coding: utf-8 -*-
"""
Created on Sun Dec 29 11:15:22 2024

@author: ramak
"""


import MetaTrader5 as mt5
import pandas as pd
import numpy as np
import datetime
from rkindicator import alpha_trend,alphatrend_cal
# Initialize MetaTrader 5 connection
if not mt5.initialize():
    print("MT5 Initialization failed")
    quit()


rates = mt5.copy_rates_from_pos('XAUUSD', mt5.TIMEFRAME_M15, 0, 1000)
df=pd.DataFrame(rates)
df['time'] = pd.to_datetime(df['time'], unit='s')
df['volume']=df['tick_volume']
df['lagspan']=df['close'].shift(26)
df2=alphatrend_cal(df.copy())


df1=alpha_trend(df)#df['close'],df['high'],df['low']
df1['outlagspan']=np.where(df1['lagspan']>df['close'],1,-1)
df1['comb']=np.where((df1['outlagspan']==1) & (df1['out']==1)& (df1['out'].shift(-1)==-1), 1,np.where((df1['outlagspan']==-1) & (df1['out']==-1)& (df1['out'].shift(-1)==1),-1,0))
print(df1)






import requests
import pandas as pd
from io import StringIO

# Define the URL
url = "https://api.bseindia.com/BseIndiaAPI/api/ProduceCSVForDate/w?strIndex=SENSEX&dtFromDate=08/02/2023&dtToDate=05/02/2025"

# Define headers to mimic a regular browser request
headers = {
    "User-Agent": "Mozilla/5.0",            # Common user agent header
    "Referer": "https://www.bseindia.com/"    # Some servers require a valid referer
}

# Make the GET request
response = requests.get(url, headers=headers)

# Check if the request was successful
if response.status_code == 200:
    # Use StringIO to convert the text data into a file-like object
    data = StringIO(response.text)
    
    # Load the CSV data into a pandas DataFrame
    df = pd.read_csv(data)
    df['Date'] = pd.to_datetime(df['Date'], format='%d-%B-%Y')
    # Display the first few rows of the DataFrame
    print(df.head())
    print(df.tail())
else:
    print(f"Error fetching data: {response.status_code}")




