# import MetaTrader5 as mt5
import warnings
import math
import json
import logging
import yaml
import threading
import enum
import pandas as pd
import urllib.parse
from finta import TA
import pymongo
from oibased import OILevel
from levelbased import HuntLevel
from strategies import TechnicalStrategy, BreakoutStrategy
from models import *
from dateutil.relativedelta import relativedelta
import time
from typing import *
import typing
import requests
from pya3 import Aliceblue
import pyotp
import datetime
import numpy as np
import asyncio
import aiohttp

import platform
import sqlite3
from NorenRestApiPy.NorenApi import  NorenApi
from flask import current_app as app  # Use Flask's logger
import urllib
import concurrent.futures
requests.get('https://github.com', verify=True)
from rkindicator import *
# mt5.initialize()
if platform.system() == 'Windows':
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

warnings.filterwarnings('ignore')
with warnings.catch_warnings():
    warnings.simplefilter("ignore", category=RuntimeWarning)
    asyncio.get_event_loop().close()
'''tf={"1m": mt5.TIMEFRAME_M1, "2m": mt5.TIMEFRAME_M2, "3m": mt5.TIMEFRAME_M3,
                         "4m": mt5.TIMEFRAME_M4, "5m": mt5.TIMEFRAME_M5, "6m": mt5.TIMEFRAME_M6,
                         "10m": mt5.TIMEFRAME_M10, "15m": mt5.TIMEFRAME_M15,"30m": mt5.TIMEFRAME_M30,
                         "1h": mt5.TIMEFRAME_H1,"4h": mt5.TIMEFRAME_H4, "1D": mt5.TIMEFRAME_D1}'''
logger = logging.getLogger()
from collections import namedtuple


#Instrument = namedtuple('Instrument', ['exchange', 'token', 'symbol','name', 'expiry', 'lot_size'])

Instrument = namedtuple('Instrument', ['exchange', 'token', 'symbol', 'name', 'expiry', 'lot_size'])


class TransactionType(enum.Enum):
    Buy = 'BUY'
    Sell = 'SELL'

class LiveFeedType(enum.IntEnum):
    MARKET_DATA     = 1
    COMPACT         = 2
    SNAPQUOTE       = 3
    FULL_SNAPQUOTE  = 4

class OrderType(enum.Enum):
    Market = 'MKT'
    Limit = 'L'
    StopLossLimit = 'SL'
    StopLossMarket = 'SL-M'

class ProductType(enum.Enum):
    Intraday = 'MIS'
    Delivery = 'CNC'
    CoverOrder = 'CO'
    BracketOrder = 'BO'
    Normal = 'NRML'


class ShoonyaApiPy(NorenApi):
    def __init__(self):
        NorenApi.__init__(self, host='https://api.shoonya.com/NorenWClientTP/', websocket='wss://api.shoonya.com/NorenWSTP/')
        global api
        api = self


class Exchange:
    def __init__(self, api,db,cred,reapi,sessionusertoken):
        self.cred=cred
        self.reapi=reapi
        self.db=db
        self.sessionusertoken=sessionusertoken
        self.real=False
        self.deltasym={}
        self.testmode=True
        self.samk={}
        self.tokdf=pd.read_csv('https://developers.stocknote.com/doc/ScripMaster.csv') 
        self.samlist=list(self.tokdf['symbolCode'])
        self.orders_collection = self.db["orders"]
        self.users_collection = self.db["users"]
        self.apis_collection = self.db["apis"]
        self.positions_collection = self.db["positions"]
        self.strategy_collection = self.db["strategies"]
        self.ohedgepositions_collection=self.db['ohedgepositions']
        self.eqstrategy_collection = self.db["eqstrategies"]
        self.opositions_collection=self.db['Opositions']
        self.epositions_collection=self.db['Epositions']
        self.history_collection = self.db["historical"]
        self.payreceipt_collection=self.db['payreceipt']
        self.subscriptionperiod_collection=self.db['subscriptionperiod']
        self.admincontrol_collection=self.db['admincontrol']
        self.stockstoday_collection=self.db['stocktoday']
        self.strategyinput_collection=self.db['strategyinput']
        self.broker_collection=self.db['broker']
        self.topbottomlist=False
        self.equitytime=0
        self.dupper={}
        self.intradayganangle={}
        self.fractalbreakoutexit={}
        self.fractalbreakoutexitsell={}
        self.fibsdf={}
        self.userstockcount={}
        self.userstocklist={}
        self.currentstocklist=[]
        self.newsignalstocklist=[]
        self.equitytransformer={}
        self.inverseequitytransformer={}
        self.topbottomsymbol=[]
        self.topbottombuylist=[]
        self.topbottomselllist=[]
        self.atmstrikelist={}
        self.breakoutexitsell={}
        self.timestamp=0
        self.Nse, self.Cds, self.Mcx, self.Nfo ,self.Bse,self.Bfo= self.contracts()
        self.symbols = ['BANKNIFTY', 'NIFTY', 'CRUDEOIL']
        self.lastupdates={}
        self.Nselist = list(self.Nse['Symbol'].unique())
        self.Nfolist = list(self.Nfo['Symbol'].unique())
        self.Cdslist = list(self.Cds['Symbol'].unique())
        self.Mcxlist = list(self.Mcx['Symbol'].unique())
        self.Bselist = list(self.Bse['Symbol'].unique())
        self.Bfolist = list(self.Bfo['Symbol'].unique())
        #self.ws=None
        user_id='srfewrew'
        apikey='dsafasdf'
        alice = Aliceblue(user_id=user_id,api_key=apikey)
        #print(alice.get_session_id())
        alice.get_contract_master("NFO")
        alice.get_contract_master("NSE")
        self.sprices = {}
        self.ws = None
        self.session_token = None
        self.date=str(datetime.datetime.now().date())
        self.symbols.extend(list(self.Mcx['TradingSymbol']))
        self.symbols.extend(list(self.Nse['TradingSymbol']))
        self.symbols.extend(list(self.Nfo['TradingSymbol']))
        self.symbols.extend(list(self.Cds['TradingSymbol']))
        self.symbols.extend(list(self.Bse['TradingSymbol']))
        self.symbols.extend(list(self.Bfo['TradingSymbol']))
        self.timeswitch={'1m':'1','2m':'2','3m':'3','5m':'5','10m':'10','15m':'15','30m':'30','1h':'60','75m':'75','2h':'120'}
        self.candleswitch={'1m':500,'2m':500,'3m':500,'5m':1000,'10m':2000,'15m':2000,'30m':5000,'1h':6000,'2h':10000}
        self.controls={'BANKNIFTY':self.admincontrol_collection.find_one({'symbol':"BANKNIFTY"}),
        'NIFTY':self.admincontrol_collection.find_one({'symbol':"NIFTY"}),
        'FINNIFTY':self.admincontrol_collection.find_one({'symbol':"FINNIFTY"}),
        'MIDCPNIFTY':self.admincontrol_collection.find_one({'symbol':"MIDCPNIFTY"}) }
        
        self.strategyinputs={'EMA':self.strategyinput_collection.find_one({'strategy':"EMA"}),
        'SSALGO':self.strategyinput_collection.find_one({'strategy':"SSALGO"}),
        'SSAUTO':self.strategyinput_collection.find_one({'strategy':"SSAUTO"}),
        'PEMA':self.strategyinput_collection.find_one({'strategy':"PEMA"}),
        'SSEQUITYFNO':self.strategyinput_collection.find_one({'strategy':"SSEQUITYFNO"}),
        'RF':self.strategyinput_collection.find_one({'strategy':"RF"}),
        }
        self.breakoutexit={}
        self.dataframes={
        'BANKNIFTY':[],
        'NIFTY':[],
        'CRUDEOIL':[],
        'FINNIFTY':[],
        'MIDCPNIFTY':[],

        'BANKNIFTY-I':[],
        'NIFTY-I':[],
        'FINNIFTY-I':[],
        'MIDCPNIFTY-I':[]
        
        ,'BANKNIFTY-II':[],
        'NIFTY-II':[],
        'FINNIFTY-II':[],
        'MIDCPNIFTY-II':[]

        ,'BANKNIFTY-III':[],
        'NIFTY-III':[],
        'FINNIFTY-III':[],
        'MIDCPNIFTY-III':[]

        }
        self.dataframe1={}
        self.dataframe2={}
        self.allpos={}
        self.userloggedin=list()
        self.usernotloggedin=list()
        self.alice=dict()
        self.shoonya=dict()
        self.ordersids=[]
        self.tank = []
        self.prices = dict()
        self.candles1m = dict()
        self.candles15m = dict()
        self.mindata = dict()
        self.loadedwatchsymbols = []
        self.oistrikelvldata = {}
        self.symbols_tok = {'NSE|26037':'FINNIFTY','NSE|26009': 'BANKNIFTY','NSE|26074':'MIDCPNIFTY',
                            'NSE|26000': 'NIFTY', self.Mcx[(self.Mcx['Symbol'] == 'CRUDEOIL') & (self.Mcx['Expiry_'].dt.date >= datetime.date.today()) & (self.Mcx['OptionType'] == 'XX')].iloc[0]['FToken']: 'CRUDEOIL'
                            , self.Mcx[(self.Mcx['Symbol'] == 'CRUDEOILM') & (self.Mcx['Expiry_'].dt.date >= datetime.date.today()) & (self.Mcx['OptionType'] == 'XX')].iloc[0]['FToken']: 'CRUDEOILM'
                            , self.Mcx[(self.Mcx['Symbol'] == 'SILVERM') & (self.Mcx['Expiry_'].dt.date >= datetime.date.today()) & (self.Mcx['OptionType'] == 'XX')].iloc[0]['FToken']: 'SILVERM'

                            , self.Mcx[(self.Mcx['Symbol'] == 'SILVERMIC') & (self.Mcx['Expiry_'].dt.date >= datetime.date.today()) & (self.Mcx['OptionType'] == 'XX')].iloc[0]['FToken']: 'SILVERMIC'

                            ,self.Nfo[(self.Nfo['Symbol'] == 'NIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[0]['FToken']:'NIFTY-I'
                            ,self.Nfo[(self.Nfo['Symbol'] == 'NIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[1]['FToken']:'NIFTY-II'
                            ,self.Nfo[(self.Nfo['Symbol'] == 'BANKNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[0]['FToken']:'BANKNIFTY-I'
                            ,self.Nfo[(self.Nfo['Symbol'] == 'BANKNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[1]['FToken']:'BANKNIFTY-II'

                            ,self.Nfo[(self.Nfo['Symbol'] == 'FINNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[0]['FToken']:'FINNIFTY-I'
                            ,self.Nfo[(self.Nfo['Symbol'] == 'FINNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[1]['FToken']:'FINNIFTY-II'
                            ,self.Nfo[(self.Nfo['Symbol'] == 'MIDCPNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[0]['FToken']:'MIDCPNIFTY-I'
                            ,self.Nfo[(self.Nfo['Symbol'] == 'MIDCPNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[1]['FToken']:'MIDCPNIFTY-II'
                            }
        self.tok_symbols = {'FINNIFTY':'NSE|26037','BANKNIFTY': 'NSE|26009','MIDCPNIFTY':'NSE|26074', 'NIFTY': 'NSE|26000', "CRUDEOIL": self.Mcx[(self.Mcx['Symbol'] == 'CRUDEOIL') & (
            self.Mcx['Expiry_'].dt.date >= datetime.date.today()) & (self.Mcx['OptionType'] == 'XX')].iloc[0]['FToken'],
        'NIFTY-I':self.Nfo[(self.Nfo['Symbol'] == 'NIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[0]['FToken']
        ,
        'NIFTY-II':self.Nfo[(self.Nfo['Symbol'] == 'NIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[1]['FToken']
        ,
        'BANKNIFTY-I':self.Nfo[(self.Nfo['Symbol'] == 'BANKNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[0]['FToken'],
        'BANKNIFTY-II':self.Nfo[(self.Nfo['Symbol'] == 'BANKNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[1]['FToken'],
        'FINNIFTY-I':self.Nfo[(self.Nfo['Symbol'] == 'FINNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[0]['FToken'],
        'FINNIFTY-II':self.Nfo[(self.Nfo['Symbol'] == 'FINNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[1]['FToken'],
        'MIDCPNIFTY-I':self.Nfo[(self.Nfo['Symbol'] == 'MIDCPNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[0]['FToken'],
        'MIDCPNIFTY-II':self.Nfo[(self.Nfo['Symbol'] == 'MIDCPNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[1]['FToken']
        ,'CRUDEOILM': self.Mcx[(self.Mcx['Symbol'] == 'CRUDEOILM') & (self.Mcx['Expiry_'].dt.date >= datetime.date.today()) & (self.Mcx['OptionType'] == 'XX')].iloc[0]['FToken']
        , 'SILVERM':self.Mcx[(self.Mcx['Symbol'] == 'SILVERM') & (self.Mcx['Expiry_'].dt.date >= datetime.date.today()) & (self.Mcx['OptionType'] == 'XX')].iloc[0]['FToken']

        , 'SILVERMIC':self.Mcx[(self.Mcx['Symbol'] == 'SILVERMIC') & (self.Mcx['Expiry_'].dt.date >= datetime.date.today()) & (self.Mcx['OptionType'] == 'XX')].iloc[0]['FToken']


        }

        self.upstoxtok_symbols = {'FINNIFTY':'NSE_INDEX|Nifty Fin Service','BANKNIFTY': 'NSE_INDEX|Nifty Bank','MIDCPNIFTY':'NSE_INDEX|NIFTY MIDCAP 150', 'NIFTY': 'NSE_INDEX|Nifty 50', 
        "CRUDEOIL": self.Mcx[(self.Mcx['Symbol'] == 'CRUDEOIL') & ( self.Mcx['Expiry_'].dt.date >= datetime.date.today()) & (self.Mcx['OptionType'] == 'XX')].iloc[0]['UToken'],
        'NIFTY-I':self.Nfo[(self.Nfo['Symbol'] == 'NIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[0]['UToken']
        ,
        'NIFTY-II':self.Nfo[(self.Nfo['Symbol'] == 'NIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[1]['UToken']
        ,
        'BANKNIFTY-I':self.Nfo[(self.Nfo['Symbol'] == 'BANKNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[0]['UToken'],
        'BANKNIFTY-II':self.Nfo[(self.Nfo['Symbol'] == 'BANKNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[1]['UToken'],
        'FINNIFTY-I':self.Nfo[(self.Nfo['Symbol'] == 'FINNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[0]['UToken'],
        'FINNIFTY-II':self.Nfo[(self.Nfo['Symbol'] == 'FINNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[1]['UToken'],
        'MIDCPNIFTY-I':self.Nfo[(self.Nfo['Symbol'] == 'MIDCPNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[0]['UToken'],
        'MIDCPNIFTY-II':self.Nfo[(self.Nfo['Symbol'] == 'MIDCPNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[1]['UToken']
        
                                    ,'CRUDEOILM': self.Mcx[(self.Mcx['Symbol'] == 'CRUDEOILM') & (self.Mcx['Expiry_'].dt.date >= datetime.date.today()) & (self.Mcx['OptionType'] == 'XX')].iloc[0]['UToken']
                            , 'SILVERM':self.Mcx[(self.Mcx['Symbol'] == 'SILVERM') & (self.Mcx['Expiry_'].dt.date >= datetime.date.today()) & (self.Mcx['OptionType'] == 'XX')].iloc[0]['UToken']

                            , 'SILVERMIC':self.Mcx[(self.Mcx['Symbol'] == 'SILVERMIC') & (self.Mcx['Expiry_'].dt.date >= datetime.date.today()) & (self.Mcx['OptionType'] == 'XX')].iloc[0]['UToken']
        }
        self.upstoxsymbols_tok = {
                    'NSE_INDEX|Nifty Fin Service': 'FINNIFTY',
                    'NSE_INDEX|Nifty Bank': 'BANKNIFTY',
                    'NSE_INDEX|NIFTY MIDCAP 150': 'MIDCPNIFTY',
                    'NSE_INDEX|Nifty 50': 'NIFTY',
                    self.Mcx[(self.Mcx['Symbol'] == 'CRUDEOIL') & (self.Mcx['Expiry_'].dt.date >= datetime.date.today()) & 
                             (self.Mcx['OptionType'] == 'XX')].iloc[0]['UToken']: "CRUDEOIL",
                    self.Nfo[(self.Nfo['Symbol'] == 'NIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & 
                             (self.Nfo['OptionType'] == 'XX')].iloc[0]['UToken']: 'NIFTY-I',
                    self.Nfo[(self.Nfo['Symbol'] == 'NIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & 
                             (self.Nfo['OptionType'] == 'XX')].iloc[1]['UToken']: 'NIFTY-II',
                    self.Nfo[(self.Nfo['Symbol'] == 'BANKNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & 
                             (self.Nfo['OptionType'] == 'XX')].iloc[0]['UToken']: 'BANKNIFTY-I',
                    self.Nfo[(self.Nfo['Symbol'] == 'BANKNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & 
                             (self.Nfo['OptionType'] == 'XX')].iloc[1]['UToken']: 'BANKNIFTY-II',
                    self.Nfo[(self.Nfo['Symbol'] == 'FINNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & 
                             (self.Nfo['OptionType'] == 'XX')].iloc[0]['UToken']: 'FINNIFTY-I',
                    self.Nfo[(self.Nfo['Symbol'] == 'FINNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & 
                             (self.Nfo['OptionType'] == 'XX')].iloc[1]['UToken']: 'FINNIFTY-II',
                    self.Nfo[(self.Nfo['Symbol'] == 'MIDCPNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & 
                             (self.Nfo['OptionType'] == 'XX')].iloc[0]['UToken']: 'MIDCPNIFTY-I',
                    self.Nfo[(self.Nfo['Symbol'] == 'MIDCPNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & 
                             (self.Nfo['OptionType'] == 'XX')].iloc[1]['UToken']: 'MIDCPNIFTY-II'
                }
        
        self.Mcxlist=list(self.Mcx['Symbol'].unique())
        self.updatelist=True
        self.symbols_expiry = {}
        self.SYMBOLDICT = dict()
        self.oi_data = {'BANKNIFTY': 0, 'NIFTY': 0, 'USDINR': 0}
        self.sublist=list(self.symbols_tok.keys())
        self.subscribe_list = []
        self.subscribe_list.extend(self.sublist)

        self.subscribe_slist=[
        ]
        self.stok_symbols = {"FINNIFTY":"-29","NIFTY":"-21","BANKNIFTY":"-22","CRUDEOIL": self.Mcx[(self.Mcx['Symbol'] == 'CRUDEOIL') & (self.Mcx['Expiry_'].dt.date >= datetime.date.today()+datetime.timedelta(days=9)) & (self.Mcx['OptionType'] == 'XX')].iloc[0]['SToken'],
        'NIFTY-I':self.Nfo[(self.Nfo['Symbol'] == 'NIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[0]['SToken'],
        'NIFTY-II':self.Nfo[(self.Nfo['Symbol'] == 'NIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[1]['SToken'],
        'BANKNIFTY-I':self.Nfo[(self.Nfo['Symbol'] == 'BANKNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[0]['SToken'],
        'BANKNIFTY-II':self.Nfo[(self.Nfo['Symbol'] == 'BANKNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[1]['SToken'],
        'FINNIFTY-I':self.Nfo[(self.Nfo['Symbol'] == 'FINNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[0]['SToken'],
        'FINNIFTY-II':self.Nfo[(self.Nfo['Symbol'] == 'FINNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[1]['SToken'],
        'MIDCPNIFTY-I':self.Nfo[(self.Nfo['Symbol'] == 'MIDCPNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[0]['SToken'],
        'MIDCPNIFTY-II':self.Nfo[(self.Nfo['Symbol'] == 'MIDCPNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[1]['SToken'],
        }
        self.symbols_stok = {
        "-29":"FINNIFTY","-21":"NIFTY","-22":"BANKNIFTY",
        self.Mcx[(self.Mcx['Symbol'] == 'CRUDEOIL') & (self.Mcx['Expiry_'].dt.date >= datetime.date.today()+datetime.timedelta(days=9)) & (self.Mcx['OptionType'] == 'XX')].iloc[0]['SToken']: 'CRUDEOIL'

                            ,self.Nfo[(self.Nfo['Symbol'] == 'NIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[0]['SToken']:'NIFTY-I'
                            ,self.Nfo[(self.Nfo['Symbol'] == 'NIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[1]['SToken']:'NIFTY-II'

                            ,self.Nfo[(self.Nfo['Symbol'] == 'BANKNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[0]['SToken']:'BANKNIFTY-I'
                            ,self.Nfo[(self.Nfo['Symbol'] == 'BANKNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[1]['SToken']:'BANKNIFTY-II'


                            ,self.Nfo[(self.Nfo['Symbol'] == 'FINNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[0]['SToken']:'FINNIFTY-I'
                            ,self.Nfo[(self.Nfo['Symbol'] == 'FINNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[1]['SToken']:'FINNIFTY-II'

                            ,self.Nfo[(self.Nfo['Symbol'] == 'MIDCPNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[0]['SToken']:'MIDCPNIFTY-I'
                            ,self.Nfo[(self.Nfo['Symbol'] == 'MIDCPNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[1]['SToken']:'MIDCPNIFTY-II'

        }
        
        for i in self.Mcxlist:
            self.stok_symbols[i]=str(self.Mcx[(self.Mcx['Symbol'] == i) & (self.Mcx['Expiry_'].dt.date >= datetime.date.today()+datetime.timedelta(days=9)) & (self.Mcx['OptionType'] == 'XX')].iloc[0]['SToken'])
            self.symbols_stok[self.stok_symbols[i]]=i
            self.tok_symbols[i]=str(self.Mcx[(self.Mcx['Symbol'] == i) & (self.Mcx['Expiry_'].dt.date >= datetime.date.today()+datetime.timedelta(days=9)) & (self.Mcx['OptionType'] == 'XX')].iloc[0]['FToken'])
            self.symbols_tok[self.tok_symbols[i]]=i
            self.upstoxtok_symbols[i]=str(self.Mcx[(self.Mcx['Symbol'] == i) & (self.Mcx['Expiry_'].dt.date >= datetime.date.today()+datetime.timedelta(days=9)) & (self.Mcx['OptionType'] == 'XX')].iloc[0]['UToken'])
            self.upstoxsymbols_tok[self.upstoxtok_symbols[i]]=i
        self.subscribe_slist = []
        self.subslist=list(self.symbols_stok.keys())
        self.subscribe_slist.extend(self.subslist)
        self.tenstrikes, self.fivestrikes, self.eodstrikes, self.all_oi = {}, {}, {}, {}
        self.Markettime = {
            'NSE': {'start': datetime.time(9, 15, 1, 0), 'end': datetime.time(15, 25, 0, 0)},
            'NFO': {'start': datetime.time(9, 15, 1, 0), 'end': datetime.time(15, 25, 0, 0)},
            'CDS': {'start': datetime.time(9, 0, 1, 0), 'end': datetime.time(16, 55, 0, 0)},
            'MCX': {'start': datetime.time(9, 0, 1, 0), 'end': datetime.time(23, 55, 0, 0)},
        }
        self.websocketretry=0
        self.lastoiupdate = {}
        self.api = api
        self.lastupdate=0
        self.feed_opened = False
        self.fibos={}
        self.fibosD={}
        self.api.start_websocket(order_update_callback=self.event_handler_order_update,
                                subscribe_callback=self.event_handler_feed_update, socket_open_callback=self.open_callback,socket_close_callback=self.close_callback)
        self.api.subscribe(self.subscribe_list)
        self.rvt={}
        self.strategies: typing.Dict[int,
                                     typing.Union[TechnicalStrategy, BreakoutStrategy]] = dict()
        self.levelbasedstrats: typing.Dict[int,
                                           typing.Union[HuntLevel, HuntLevel]] = dict()
        self.oibasedstrats: typing.Dict[int,
                                        typing.Union[OILevel, OILevel]] = dict()
        self.breakoutstrats: typing.Dict[int,
                                           typing.Union[HuntLevel, HuntLevel]]=dict()
        self.trades = []
        self.fakeorders={}
        self.positions={}
        self.closedpositions={}
        self.positionsids=[]
        self.ostrategies=[]
        self.marketdays=7
        self.nurbiatrade={}
        self.nurbiatradelist=[]
        self.stocksunfil=list(self.Nfo[(self.Nfo['OptionType']=='XX') & (self.Nfo['Instrument']=='FUTSTK')]['Symbol'].unique())
        self.nsestocksunfil=[]
        self.stocks=[]

        for i in self.stocksunfil:
            if 'NSETEST' not in i:
                self.stocks.append(i)
        for i in self.stocks:
            self.nsestocksunfil.append(self.Nse[self.Nse['Symbol']==i].to_dict('records')[0])
        self.nsestocksunfil=pd.DataFrame(self.nsestocksunfil)
        self.travel={}
        
        self.logs = []
        self.reconnect = True

        self.histsymbols=['SILVERMIC','FINNIFTY', 'BANKNIFTY', 'MIDCPNIFTY', 'NIFTY', 'CRUDEOIL','SILVER', 'NIFTY-I', 'NIFTY-II', 'BANKNIFTY-I', 'BANKNIFTY-II', 'FINNIFTY-I', 'FINNIFTY-II', 'MIDCPNIFTY-I', 'MIDCPNIFTY-II', 'CRUDEOILM', 'SILVERM', 'NATURALGAS', 'NATGASMINI']#datadf=list(self.history_collection.find({'symbol':'BANKNIFTY'}).sort('_id', pymongo.DESCENDING).limit(5000))
        
        for i in list(self.tok_symbols.keys()):
            self.hist(i, tf="1",initial=True)
        print('Rk is fff')
        print(self.upstoxtok_symbols)
        print('Rk is done')
        t1 = threading.Thread(target=self._loginusers)
        t1.start()
        t11 = threading.Thread(target=self._shoonyaloginusers)
        t11.start()
        t2 = threading.Thread(target=self._reloginusers)
        t2.start()
        t21 = threading.Thread(target=self._shoonyareloginusers)
        t21.start()
        t2_ = threading.Thread(target=self._dataloader)
        t2_.start()
        

        t21_ = threading.Thread(target=self.fiboNse)
        t21_.start()
        

        t21_ = threading.Thread(target=self.intradaybuysellNse)
        t21_.start()
        #t21_ = threading.Thread(target=self._dataequityloader)
        #t21_.start()
        t23_ = threading.Thread(target=self._positionshold)
        t23_.start()

        websocket_thread = threading.Thread(target=self.run_websocket)
        websocket_thread.daemon = True 
        websocket_thread.start()
        #t24_ = threading.Thread(target=self.equitydayhist)
        #t24_.start()

        t3 = threading.Thread(target=self._datascript)
        t3.start()
        #t311 = threading.Thread(target=self._dataequityscript)
        #t311.start()
        t32 = threading.Thread(target=self._dataorderscript)
        t32.start()
        
        t32 = threading.Thread(target=self.equityhisrun)
        t32.start()

        t33 = threading.Thread(target=self._mangeshswapmethod)
        t33.start()

        t5=threading.Thread(target=self._stopnotsubusers)
        t5.start()
        #print(' ia m, ultimate ')
        #print(self.dataframes.keys())
        print(self.prices)
    def append_travel_level(self,symbol,condition, level):
        if symbol not in self.travel:
            self.travel[symbol]=['At 0']
        if symbol in self.travel and condition :
            if  len(self.travel[symbol])>0 and self.travel[symbol][-1] != level:
                self.travel[symbol].append(level)

    def _loginusers(self):
        try:
            import concurrent.futures

            def process_item(item):
                print(item['user'])
                user=item['user']
                user_id = item['apikey']
                api_key = item['apisecret']
                alice_instance = Aliceblue(user_id=user_id, api_key=api_key)
                session_id = alice_instance.get_session_id()
                print(session_id)
                return user, alice_instance,session_id

            # Assuming list(self.apis_collection.find()) returns a list of items
            items =[]# list(self.apis_collection.find())

            # You can adjust the number of processes as needed
            items1=[]
            dd=pd.DataFrame(list(self.subscriptionperiod_collection.find()))
            dd['end']=pd.to_datetime(dd['end'])
            dd['result']=dd['end']>=pd.to_datetime(datetime.datetime.now())
            dd=dd[dd['result']==True]
            items1=list(dd['user'])
            for i in items:
                    if i['user'] in items1:
                        try:
                            j = self.broker_collection.find_one({'user': i['user']})
                            if j and j.get('selectedbroker') == 'aliceblue':
                                user_data = self.apis_collection.find_one({'user': i['user'], 'broker': 'aliceblue'})
                                if user_data:
                                    items.append(dict(user_data))
                        except Exception as e:
                            print(f"Error processing user {i['user']} {j}: {e}")  
            print(items)


            num_threads = 2

            with concurrent.futures.ThreadPoolExecutor(max_workers=num_threads) as executor:
                results = list(executor.map(process_item, items))
            # Assuming self.alice is a dictionary
            #if results:
            for user_id, alice_instance,session_id in results:
                print(session_id)
                if 'sessionID' in list(session_id.keys()):
                    self.alice[user_id] = alice_instance
                    self.userloggedin.append(user_id)
                else:
                    #if user_id not in self.usernotloggedin:
                    self.usernotloggedin.append(user_id)
        except:
            time.sleep(20)
            pass

    def _shoonyaloginusers(self):
        try:
            import concurrent.futures

            def process_item(item):
                #print(item)
                print(item['user'])
                z=self.db['shoonyaloginsess'].find_one({'usr':item['usr'],'date':str(datetime.datetime.now().date())})
                #if self.cred['user']!=item['usr']:
                api = ShoonyaApiPy()
                #ret = api.login(userid=item['usr'], password=item['pwd'], twoFA=str(pyotp.TOTP(item['factor2']).now()), vendor_code=item['usr']+'_U', api_secret=item['apikey'], imei='abc1234')
                
                
                if z:
                    ret = api.set_session(userid= item['usr'], password = item['pwd'], usertoken= self.db['shoonyaloginsess'].find_one({'usr':item['usr'],'date':str(datetime.datetime.now().date())})['session'])
                    print('already login')
                    j=(api.get_quotes('NSE','Nifty 50'))

                    ret={'susertoken': self.db['shoonyaloginsess'].find_one({'usr':item['usr'],'date':str(datetime.datetime.now().date())})['session']}
                    if j is None:
                        ret = api.login(userid=item['usr'], password=item['pwd'], twoFA=str(pyotp.TOTP(item['factor2']).now()), vendor_code=item['usr']+'_U', api_secret=item['apikey'], imei='abc1234')
                        self.db['shoonyaloginsess'].update_one(
                            {'usr': item['usr']},  # Filter to match the user document
                            {
                                '$set': {
                                    'date': str(datetime.datetime.now().date()),  # Update the date
                                    'session': ret['susertoken']         # Update the session token
                                }
                            },
                            upsert=True  # Insert the document if it doesn't exist
                        )
                        print('relogin double')
                        print(api.get_quotes('NSE','Nifty 50'))
                        
                else:
                    ret = api.login(userid=item['usr'], password=item['pwd'], twoFA=str(pyotp.TOTP(item['factor2']).now()), vendor_code=item['usr']+'_U', api_secret=item['apikey'], imei='abc1234')
                    self.db['shoonyaloginsess'].update_one(
                        {'usr': item['usr']},  # Filter to match the user document
                        {
                            '$set': {
                                'date': str(datetime.datetime.now().date()),  # Update the date
                                'session': ret['susertoken']         # Update the session token
                            }
                        },
                        upsert=True  # Insert the document if it doesn't exist
                    )
                    print('relogin')
                return item['user'], api,ret

            # Assuming list(self.apis_collection.find()) returns a list of items
            items =[]# list(self.apis_collection.find())

            # You can adjust the number of processes as needed
            items1=[]
            dd=pd.DataFrame(list(self.subscriptionperiod_collection.find()))
            dd['end']=pd.to_datetime(dd['end'])
            dd['result']=dd['end']>=pd.to_datetime(datetime.datetime.now())
            dd=dd[dd['result']==True]
            items1=list(dd['user'])
            for i in items1:
                print(i)
                try:
                    j=self.broker_collection.find_one({'user':i})
                    if j['selectedbroker']=='shoonya':
                        items.append(dict(self.apis_collection.find_one({'user':i,'broker':'shoonya'})))
                except:
                    pass
            #print(items)


            num_threads = 2

            with concurrent.futures.ThreadPoolExecutor(max_workers=num_threads) as executor:
                results = list(executor.map(process_item, items))
            # Assuming self.alice is a dictionary
            #if results:
            for user_id, instance,session_id in results:
                print(session_id)
                if session_id is not None and 'susertoken' in list(session_id.keys()):
                    self.shoonya[user_id] = instance
                    self.userloggedin.append(user_id)
                else:
                    #if user_id not in self.usernotloggedin:
                    self.usernotloggedin.append(user_id)
        except:
            time.sleep(20)
            print('exjhfuhsdouifdsiou')
            pass
    def _reloginusers(self):
        while True:

                #try:

                #print(self.userloggedin)
                #if self.usernotloggedin:
                import concurrent.futures

                def process_item(item):
                    user=item['user']
                    user_id = item['apikey']
                    api_key = item['apisecret']
                    alice_instance = Aliceblue(user_id=user_id, api_key=api_key)
                    print(item)
                    print(alice_instance)
                    session_id = alice_instance.get_session_id()
                    return user, alice_instance,session_id

                # Assuming list(self.apis_collection.find()) returns a list of items
                items = list(self.apis_collection.find({'user': {'$nin': self.userloggedin},'broker':'aliceblue'}))
                #print('items')
                self.userloggedin=list(set(self.userloggedin))
                #print(self.userloggedin)
                #print(items)
                items2=[]

                dd=pd.DataFrame(list(self.subscriptionperiod_collection.find()))
                dd['end']=pd.to_datetime(dd['end'])
                dd['result']=dd['end']>=pd.to_datetime(datetime.datetime.now())
                dd=dd[dd['result']==True]
                items1=list(dd['user'])

                for i in items:
                    if i['user'] in items1:
                        try:
                            j = self.broker_collection.find_one({'user': i['user']})
                            if j and j.get('selectedbroker') == 'aliceblue':
                                user_data = self.apis_collection.find_one({'user': i['user'], 'broker': 'aliceblue'})
                                if user_data:
                                    items2.append(dict(user_data))
                        except Exception as e:
                            print(f"Error processing user {i['user']} {j}: {e}")  # Replace with logging if needed

                # You can adjust the number of processes as needed
                
                items=items2
                num_threads = 2

                with concurrent.futures.ThreadPoolExecutor(max_workers=num_threads) as executor:
                    results = list(executor.map(process_item, items2))
                # Assuming self.alice is a dictionary
                
                for user_id, alice_instance,session_id in results:
                    #print(session_id)
                    if 'sessionID' in list(session_id.keys()):
                        self.alice[user_id] = alice_instance
                        self.userloggedin.append(user_id)
                        
                    else:
                        if user_id not in self.usernotloggedin:
                            self.usernotloggedin.append(user_id)
                time.sleep(1)
                #except:
                #time.sleep(20)
                #pass

    def getIntraDayData(self,instrument: str):
        instrument = urllib.parse.quote(instrument)
        url = f'https://api-v2.upstox.com/historical-candle/intraday/{instrument}/1minute'
        
        headers = {
            'accept': 'application/json',
            'Api-Version': '2.0'
        }

        try:
            response = requests.get(url, headers=headers, timeout=10)
            return response.json() if response.status_code == 200 else {
                'error': f'HTTP {response.status_code}',
                'message': response.json()
            }
        except requests.RequestException as e:
            return {'error': 'Request failed', 'message': str(e)}


    def getHistDayData(self,instrument: str,start,end):
        import urllib
        instrument = urllib.parse.quote(instrument)
        url = f'https://api-v2.upstox.com/historical-candle/{instrument}/1minute/{end}/{start}'
        
        headers = {
            'accept': 'application/json',
            'Api-Version': '2.0'
        }
        try:
            response = requests.get(url, headers=headers, timeout=10)
            return response.json() if response.status_code == 200 else {
                'error': f'HTTP {response.status_code}',
                'message': response.json()        }
        
        except requests.RequestException as e:
            return {'error': 'Request failed', 'message': str(e)}

    def get_atm_strike(self,price, step):
        return round(price / step) * step

    def _shoonyareloginusers(self):
        while True:
            try:

                #print(self.usernotloggedin)
                #if self.usernotloggedin:
                import concurrent.futures

                def process_item(item):
                    print(item)
                    print(item['user'])
                    z=self.db['shoonyaloginsess'].find_one({'usr':item['usr'],'date':str(datetime.datetime.now().date())})
                    #if self.cred['user']!=item['usr']:
                    api = ShoonyaApiPy()
                    #ret = api.login(userid=item['usr'], password=item['pwd'], twoFA=str(pyotp.TOTP(item['factor2']).now()), vendor_code=item['usr']+'_U', api_secret=item['apikey'], imei='abc1234')
                    
                    
                    if z:
                        ret = api.set_session(userid= item['usr'], password = item['pwd'], usertoken= self.db['shoonyaloginsess'].find_one({'usr':item['usr'],'date':str(datetime.datetime.now().date())})['session'])
                        print('already login')
                        j=(api.get_quotes('NSE','Nifty 50'))
                        ret={'susertoken': self.db['shoonyaloginsess'].find_one({'usr':item['usr'],'date':str(datetime.datetime.now().date())})['session']}
                        if j is None:
                            ret = api.login(userid=item['usr'], password=item['pwd'], twoFA=str(pyotp.TOTP(item['factor2']).now()), vendor_code=item['usr']+'_U', api_secret=item['apikey'], imei='abc1234')
                            self.db['shoonyaloginsess'].update_one(
                                {'usr': item['usr']},  # Filter to match the user document
                                {
                                    '$set': {
                                        'date': str(datetime.datetime.now().date()),  # Update the date
                                        'session': ret['susertoken']         # Update the session token
                                    }
                                },
                                upsert=True  # Insert the document if it doesn't exist
                            )
                            print('relogin double')
                            print(api.get_quotes('NSE','Nifty 50'))
                            
                    else:
                        ret = api.login(userid=item['usr'], password=item['pwd'], twoFA=str(pyotp.TOTP(item['factor2']).now()), vendor_code=item['usr']+'_U', api_secret=item['apikey'], imei='abc1234')
                        self.db['shoonyaloginsess'].update_one(
                            {'usr': item['usr']},  # Filter to match the user document
                            {
                                '$set': {
                                    'date': str(datetime.datetime.now().date()),  # Update the date
                                    'session': ret['susertoken']         # Update the session token
                                }
                            },
                            upsert=True  # Insert the document if it doesn't exist
                        )
                        print('relogin')
                    return item['user'], api,ret

                # Assuming list(self.apis_collection.find()) returns a list of items
                items = list(self.apis_collection.find({'user': {'$nin': self.userloggedin},'broker':'shoonya'}))
                #print('items')
                self.userloggedin=list(set(self.userloggedin))
                #print(self.userloggedin)
                #print(items)
                items2=[]
                dd=pd.DataFrame(list(self.subscriptionperiod_collection.find()))
                dd['end']=pd.to_datetime(dd['end'])
                dd['result']=dd['end']>=pd.to_datetime(datetime.datetime.now())
                dd=dd[dd['result']==True]
                items1=list(dd['user'])
                for i in items:
                    if i['user'] in items1:
                        j=self.broker_collection.find_one({'user':i})
                        if j['selectedbroker']=='shoonya':
                            items2.append(dict(self.apis_collection.find_one({'user': i['user'],'broker':'shoonya'})))
                # You can adjust the number of processes as needed
                
                items=items2
                num_threads = 2

                with concurrent.futures.ThreadPoolExecutor(max_workers=num_threads) as executor:
                    results = list(executor.map(process_item, items))
                # Assuming self.alice is a dictionary
                for user_id, instance,session_id in results:
                    #print(session_id)
                    if session_id is not None and 'susertoken' in list(session_id.keys()):
                        self.shoonya[user_id] = instance
                        self.userloggedin.append(user_id)
                    else:
                        #if user_id not in self.usernotloggedin:
                        self.usernotloggedin.append(user_id)

                time.sleep(60*5)
            except:
                time.sleep(20)
                pass
    def _stopnotsubusers(self):
        while True:
            try:
                if (datetime.datetime.today().weekday() < self.marketdays) and datetime.time(9,30) < datetime.datetime.now().time() and datetime.time(15,28) > datetime.datetime.now().time():
                    uss=pd.DataFrame(list(self.subscriptionperiod_collection.find()))
                    if not uss.empty:
                        uss['end']=pd.to_datetime(uss['end'])#+pd.Timedelta(days=1)
                        uss=uss[uss['end']<datetime.datetime.now()]
                        stopuser=list(uss['user'])
                        for st in stopuser:
                            sst=self.strategy_collection.find({'user':st,'status':'opened'})
                            for ss in sst:
                                self.strategy_collection.update_one({'botcode':ss['botcode'],'user':st}, {'$set': {'status':'paused'} })

                time.sleep(60*60)
            except:
                time.sleep(20)
                pass

    def _positionshold(self):
        while True:
            try:
                # Fetch the list of open positions
                g = list(self.opositions_collection.find({'status': {'$in': ['open']}}))
                
                # Initialize a dictionary to hold positions by user
                z = {}
                
                # Group positions by user
                for i in g:
                    if 'user' in i:
                        if i['user'] not in z:
                            z[i['user']] = []
                        del i['_id']
                        z[i['user']].append(i)
                
                # Update self.allpos with the grouped positions
                for user, positions in z.items():
                    if user not in self.allpos:
                        self.allpos[user] = []
                    self.allpos[user] = positions
                for user in list(self.allpos.keys()):
                    if user not in list(z.keys()):
                        self.allpos[user]=[]
                #print(self.allpos)
                time.sleep(1)
            except:
                pass
    def _dataloader(self):
        #tt=self.hist('BANKNIFTY')
        #self.history_collection = self.db["historical"]
        for i in list(self.tok_symbols.keys()):
            self.hist(i, tf="1",initial=True)
        #self.hist('CRUDEOIL', tf="1",initial=True)
        #t=pd.to_timedelta(1, unit='minute')
        #symbols = list(self.tok_symbols.keys()).copy()#['BANKNIFTY', 'NIFTY', 'FINNIFTY','MIDCPNIFTY','BANKNIFTY-I', 'NIFTY-I', 'FINNIFTY-I','MIDCPNIFTY-I','BANKNIFTY-II', 'NIFTY-II', 'FINNIFTY-II','MIDCPNIFTY-II']
        #print(datadf)
        #self.dataframes['BANKNIFTY']=[]
        #print(self.dataframes.keys())
        
        while True:
         
            try:
                #print('tannng')
                if ((datetime.datetime.today().weekday() < self.marketdays) and datetime.time(8,59) < datetime.datetime.now().time() and datetime.time(23,40) > datetime.datetime.now().time()) or self.testmode:
                    # Check if it's been more than 2 minutes since the last update
                    #print('juuuuuuuuuuuuuuuuuuuttttttttt')
                    
                    with concurrent.futures.ThreadPoolExecutor() as executor:
                        futures = [executor.submit(lambda symbol: self.hist(symbol, '1', False), symbol) for symbol in self.histsymbols]

                        for future in concurrent.futures.as_completed(futures):
                            result = future.result()


                        #print('I am done with that')
                        #print(self.prices)
                        #print(self.lastupdate)

                        #self.dataframes['BANKNIFTY']=list(self.history_collection.find({'symbol':'BANKNIFTY'}).sort('_id', pymongo.DESCENDING).limit(5000))[::-1]
                        
                        # Pause for 1 second before the next iteration
                #self.api.subscribe(self.subscribe_list)
                time.sleep(1)
            except Exception as e:
                # Print any exception that occurs during data loading
                print(f'Data Loader Error: {e}')
                print(symbols)
                time.sleep(30)
                pass
    def _dataloader1(self):
        #tt=self.hist('BANKNIFTY')
        #self.history_collection = self.db["historical"]
        for i in list(self.tok_symbols.keys()):
            self.hist(i, tf="1",initial=True)
        #self.hist('CRUDEOIL', tf="1",initial=True)
        #t=pd.to_timedelta(1, unit='minute')
        #symbols = list(self.tok_symbols.keys()).copy()#['BANKNIFTY', 'NIFTY', 'FINNIFTY','MIDCPNIFTY','BANKNIFTY-I', 'NIFTY-I', 'FINNIFTY-I','MIDCPNIFTY-I','BANKNIFTY-II', 'NIFTY-II', 'FINNIFTY-II','MIDCPNIFTY-II']
        symbols=['SILVERMIC','FINNIFTY', 'BANKNIFTY', 'MIDCPNIFTY', 'NIFTY', 'CRUDEOIL','SILVER', 'NIFTY-I', 'NIFTY-II', 'BANKNIFTY-I', 'BANKNIFTY-II', 'FINNIFTY-I', 'FINNIFTY-II', 'MIDCPNIFTY-I', 'MIDCPNIFTY-II', 'CRUDEOILM', 'SILVERM', 'NATURALGAS', 'NATGASMINI']#datadf=list(self.history_collection.find({'symbol':'BANKNIFTY'}).sort('_id', pymongo.DESCENDING).limit(5000))
        #print(datadf)
        #self.dataframes['BANKNIFTY']=[]
        #print(self.dataframes.keys())
        
        while True:
         
            try:
                #print('tannng')
                if ((datetime.datetime.today().weekday() < self.marketdays) and datetime.time(8,59) < datetime.datetime.now().time() and datetime.time(23,40) > datetime.datetime.now().time()) or self.testmode:
                    # Check if it's been more than 2 minutes since the last update
                    print('juuuuuuuuuuuuuuuuuuuttttttttt')
                    print(self.lastupdate)
                    if pd.to_datetime(datetime.datetime.now()) > (pd.to_datetime(self.lastupdate,format='%d-%m-%Y %H:%M:%S') + pd.to_timedelta(2, unit='minute')):
                        print('kutttttttttttta')
                        with concurrent.futures.ThreadPoolExecutor() as executor:
                            futures = [executor.submit(lambda symbol: self.hist(symbol, '1', False), symbol) for symbol in symbols]

                            for future in concurrent.futures.as_completed(futures):
                                result = future.result()


                        #print('I am done with that')
                        #print(self.prices)
                        #print(self.lastupdate)

                        #self.dataframes['BANKNIFTY']=list(self.history_collection.find({'symbol':'BANKNIFTY'}).sort('_id', pymongo.DESCENDING).limit(5000))[::-1]
                        
                        # Pause for 1 second before the next iteration
                #self.api.subscribe(self.subscribe_list)
                time.sleep(1)
            except Exception as e:
                # Print any exception that occurs during data loading
                print(f'Data Loader Error: {e}')
                print(symbols)
                time.sleep(30)
                pass
    def _dataequityloader(self):

        
        while True:
         
            try:

                if (self.testmode) or ((datetime.datetime.today().weekday() < self.marketdays) and datetime.time(8,59) < datetime.datetime.now().time() and datetime.time(15,28) > datetime.datetime.now().time()):
                    # Check if it's been more than 2 minutes since the last update
                    if (self.testmode) or pd.to_datetime(datetime.datetime.now()) > (pd.to_datetime(self.lastupdate,format='%d-%m-%Y %H:%M:%S') + pd.to_timedelta(2, unit='minute')):
                        
                        # List of symbols to fetch data for
                        #print(self.topbottomlist)
                        # Use ThreadPoolExecutor for concurrent data fetching
                        #with concurrent.futures.ThreadPoolExecutor() as executor:
                            # Fetch historical data for each symbol concurrently
                            #results = list(executor.map(self.hist, [symbols, '1', False]))
                        #    results = list(executor.map(lambda symbol: self.hist(symbol, '1', False), symbols))
                        #with concurrent.futures.ThreadPoolExecutor(max_workers=6) as executor:
                        #    results = list(executor.map(lambda symbol: self.hist(symbol, '1', True), symbols))

                        with concurrent.futures.ThreadPoolExecutor() as executor:
                            futures = [executor.submit(lambda symbol: self.hist(symbol, '1', True), symbol) for symbol in self.topbottomsymbol]

                            for future in concurrent.futures.as_completed(futures):
                                result = future.result()


                        #print('I am done with that')
                        #print(self.prices)
                        #print(self.lastupdate)

                        #self.dataframes['BANKNIFTY']=list(self.history_collection.find({'symbol':'BANKNIFTY'}).sort('_id', pymongo.DESCENDING).limit(5000))[::-1]
                        
                        # Pause for 1 second before the next iteration
                #self.api.subscribe(self.subscribe_list)
                time.sleep(1)

            except Exception as e:
                # Print any exception that occurs during data loading
                print(f'EQ Data Loader Error: {e}')
                time.sleep(30)
                pass
    def _mangeshswapmethod(self):

        
        while True:
         
            try:

                if (self.testmode) or ((datetime.datetime.today().weekday() < self.marketdays) and datetime.time(8,59) < datetime.datetime.now().time() and datetime.time(23,28) > datetime.datetime.now().time()):

                    import requests
                    import urllib.parse

                    symbols={ 'BANKNIFTY': 'NSE_INDEX|Nifty Bank','NIFTY': 'NSE_INDEX|Nifty 50'}
                    symbolprice={}
                    import datetime
                    rvt={}
                    for sym in symbols:
                        step=100
                        if sym=='NIFTY':
                            step=50
                        #data=getHistDayData(symbols[sym])
                        #start=datetime.datetime.now()-datetime.timedelta(days=30,hours=0)
                        #end=datetime.datetime.now()
                        
                        #data=((getHistDayData(symbols[sym],start.strftime('%Y-%m-%d'),end.strftime('%Y-%m-%d'))))
                        fileUrl = 'https://assets.upstox.com/market-quote/instruments/exchange/complete.csv.gz'

                        # Load and preprocess the symbol data
                        symboldf = pd.read_csv(fileUrl)
                        symboldf['expiry'] = pd.to_datetime(symboldf['expiry']).apply(lambda x: x.date())
                        #symboldf=symboldf[symboldf['name']=='NIFTY']
                        symboldf=symboldf[symboldf['name']==sym]
                        symboldf=symboldf.sort_values(by='expiry')
                        
                        expiry=symboldf['expiry'].unique()[0]
                        #print(expiry)
                        symboldf=symboldf[symboldf['expiry']==expiry]
                        
                        impact_options=[]
                        data=self.getIntraDayData(symbols[sym])
                        if not 'error' in list(data.keys()):
                            #print(data)
                            data=data['data']['candles']
                            #print(data[-1][1])
                            openingprice=float(data[-1][4])
                            symbolprice[sym]=self.get_atm_strike(openingprice, step)
                        else:
                            print(data)
                        delta=3
                        if sym == 'BANKNIFTY':
                            delta=4
                        for zer in range(0,delta):
                            if zer==0:
                                impact_options.append(symbolprice[sym])
                            else:
                                impact_options.append(symbolprice[sym]+(step*zer))
                                impact_options.append(symbolprice[sym]-(step*zer))
                        #print(impact_options)
                        strikes=(symboldf[symboldf['strike'].isin(impact_options)])
                        ce_strike=strikes[strikes['option_type']=='CE']
                        pe_strike=strikes[strikes['option_type']=='PE']
                        ce=[]
                        pe=[]
                        for index, row in pe_strike.iterrows(): 
                            
                            data=self.getIntraDayData(f'NSE_FO|{row["exchange_token"]}')
                            #print(data)
                            
                            if not 'error' in list(data.keys()):
                                data=data['data']['candles']
                                #print(ret1[-1][1])
                                data=pd.DataFrame(data,columns=['time', 'open', 'high', 'low', 'close', 'volume', 'OI'])
                                if len(data)>4:
                                    #print(data)
                                    
                                    df=pd.DataFrame(data[-5:],columns=['time', 'open', 'high', 'low', 'close', 'volume', 'None'])
                                    #print(df)
                                    
                                    k={'open':df['open'].iloc[-1],'high':df['high'].max(),'low':df['low'].min(),'close':df['close'].iloc[0],'Option_type':'PE','strike':row['strike'] ,'lastcandleclose':data['close'].iloc[0]
                                       ,'Todayhigh':data['high'].max(),'Exchange_token':f'NSE_FO|{row["exchange_token"]}','token':row["exchange_token"]}
                                    #print(k)
                                    pe.append(k)
                        for index, row in ce_strike.iterrows(): 
                            
                            data=self.getIntraDayData(f'NSE_FO|{row["exchange_token"]}')
                            #print(data)
                            
                            if not 'error' in list(data.keys()):
                                data=data['data']['candles']
                                #print(ret1[-1][1])
                                data=pd.DataFrame(data,columns=['time', 'open', 'high', 'low', 'close', 'volume', 'OI'])
                                if len(data)>4:
                                    #print(data)
                                    
                                    df=pd.DataFrame(data[-5:],columns=['time', 'open', 'high', 'low', 'close', 'volume', 'None'])
                                    #print(df)
                                    
                                    k={'open':df['open'].iloc[-1],'high':df['high'].max(),'low':df['low'].min(),'close':df['close'].iloc[0],'Option_type':'CE','strike':row['strike'] ,'lastcandleclose':data['close'].iloc[0],
                                       'Todayhigh':data['high'].max(),'Exchange_token':f'NSE_FO|{row["exchange_token"]}','token':row["exchange_token"]}
                                    #print(k)
                                    ce.append(k)
                        pe=pd.DataFrame(pe)
                        ce=pd.DataFrame(ce)
                        rvt[sym]=[]
                        for i in range(0,len(ce)):
                            #print(ce.iloc[i])
                            cc=ce.iloc[i]
                            #print('ce')
                            for j in range(0,len(pe)):
                                #print(pe.iloc[j])
                                pp=pe.iloc[j]
                                out={'CE':cc['strike'],'PE':pp['strike'],'ce_open':cc['open'],'ce_high':cc['high'],'ce_low':cc['low'],'ce_close':cc['close']
                                 ,'pe_open':pp['open'],'pe_high':pp['high'],'pe_low':pp['low'],'pe_close':pp['close'],
                                 'CE_match':[((pp['high']>cc['low']) and (pp['high']<cc['high'])),
                                             ((pp['low']>cc['low']) and (pp['low']<cc['high'])),
                                             ((pp['open']>cc['low']) and (pp['open']<cc['high'])),
                                             ((pp['close']>cc['low']) and (pp['close']<cc['high']))],
                                 
                                 
                                 'PE_match':[((cc['high']>pp['low']) and (cc['high']<pp['high'])),
                                             ((cc['low']>pp['low']) and (cc['low']<pp['high'])),
                                             ((cc['open']>pp['low']) and (cc['open']<pp['high'])),
                                             ((cc['close']>pp['low']) and (cc['close']<pp['high']))]  }
                                out['CE_T']=sum(out['CE_match'])
                                out['PE_T']=sum(out['PE_match'])
                                out['CE_Entry']=out['pe_high']
                                out['CE_SL']=out['pe_low']
                                out['CE_TP1']=out['pe_high']*1.2611
                                out['CE_TP2']=out['pe_high']*1.5
                                out['CE_TP3']=out['pe_high']*1.7389
                                
                                out['PE_Entry']=out['ce_high']
                                out['PE_SL']=out['ce_low']
                                out['PE_TP1']=out['ce_high']*1.2611
                                out['PE_TP2']=out['ce_high']*1.5
                                out['PE_TP3']=out['ce_high']*1.7389
                                out['Openprice']=openingprice
                                out['OpenpriceDist']=abs(openingprice-out['CE'])
                                out['CE_recentclose']=cc['lastcandleclose']
                                out['PE_recentclose']=pp['lastcandleclose']
                                out['CE_side']=1 if out['CE_recentclose']>out['CE_Entry'] and out['PE_recentclose']<out['PE_SL'] else 0
                                out['PE_side']=1 if out['PE_recentclose']>out['PE_Entry'] and out['CE_recentclose']<out['CE_SL'] else 0
                                out['CE_targethit']=sum([(cc['Todayhigh']>out['CE_TP1']),(cc['Todayhigh']>out['CE_TP2']),(cc['Todayhigh']>out['CE_TP3'])])
                                out['PE_targethit']=sum([(pp['Todayhigh']>out['PE_TP1']),(pp['Todayhigh']>out['PE_TP2']),(pp['Todayhigh']>out['PE_TP3'])])
                                out['tradedist']=abs(out['CE_Entry']-out['PE_Entry'])
                                out['HH']=max(out['ce_high'],out['pe_high'])
                                out['LL']=min(out['ce_low'],out['pe_low'])
                                out['HH+LL']=out['HH']+out['LL']
                                out['CUBE']=math.pow(out['HH+LL'],1/3)
                                out['SQR']=math.pow(out['CUBE'], 2)
                                out['AVG']=out['HH+LL']/2
                                out['Mid']=out['AVG']
                                out['SP']=abs(out['SQR']-out['AVG'])
                                out['NP']=out['Mid']+out['SQR']
                                
                                out['_26.11']=((out['NP']-out['SP'])*0.2611)+out['SP']
                                out['_73.89']=(out['NP']-(out['NP']-out['SP'])*0.2611)
                                out['L0']=out['SP']
                                out['L1']=out['_26.11']
                                out['L2']=out['Mid']
                                out['L3']=out['_73.89']
                                out['L4']=out['NP']
                                out['CE_Token']=cc['Exchange_token']
                                out['CE_Token1']=cc['token']
                                
                                out['PE_Token']=pp['Exchange_token']
                                out['PE_Token1']=pp['token']
                                del out['HH'],out['LL'],out['HH+LL'],out['CUBE'],out['SQR'],out['AVG'],out['Mid'],out['SP'],out['NP'],out['_26.11'],out['_73.89'],out['CE_recentclose'],out['PE_recentclose'], out['Openprice'],out['ce_open'],out['ce_high'],out['ce_low'],out['ce_close'],out['pe_open'],out['pe_high'],out['pe_low'],out['pe_close']
                                #out#out
                                #if out['CE_T']>0 and out['PE_T']>0:
                                if (out['CE_T']>1 and out['PE_T']>1):# or (out['CE_T']>0 and out['PE_T']>1):
                                    
                                    del out['CE_match'],out['PE_match']
                                    rvt[sym].append(out)
                                    #print(out)
                        rvt[sym] = pd.DataFrame(rvt[sym]).sort_values(by="OpenpriceDist", ascending=True).reset_index()
                        #del rvt[sym]['OpenpriceDist']

                        
                        try:
                            rvt[sym]['Dist']=(rvt[sym]['CE']-rvt[sym]['PE']).apply(abs)
                            #rvt[sym]=rvt[sym].iloc[:4]
                            
                            self.rvt[sym] = pd.DataFrame(rvt[sym]).sort_values(by=["OpenpriceDist", "Dist"], ascending=[True, True])
                        except:
                            pass



                if 'BANKNIFTY' in list(self.rvt.keys()) and 'NIFTY' in list(self.rvt.keys()):
                    if not self.rvt['BANKNIFTY'].empty  and not self.rvt['NIFTY'].empty:
                        break
                        #continue
                time.sleep(2)

            except Exception as e:
                # Print any exception that occurs during data loading
                print(f'Mangesh Swap Error: {e}')
                time.sleep(30)
                pass
                



    async def shoonya_intradayhist(self, session, exch, tok, start, end, interval):
        values = {
            'ordersource': 'API',
            'uid': self.cred['user'],
            'exch': exch,
            'token': str(tok),
            'st': str(start.timestamp()),
            'et': str(end.timestamp()) if end else None,
            'intrv': str(interval) if interval else None
        }

        payload = 'jData=' + json.dumps(values) + f'&jKey={self.sessionusertoken}'
        url = "https://api.shoonya.com/NorenWClientTP/TPSeries"

        async with session.post(url, data=payload) as res:
            if res.status == 200:
                res_text = await res.text()
                resDict = json.loads(res_text)
                return resDict
            else:
                error_text = await res.text()
                print(f"Error {res.status}: {error_text}")
                return None

    async def shoonya_process_row(self, session, row):
        try:
            symbol = row['TradingSymbol']
            exch = row['Exchange']
            instrument = row['Token']
            await asyncio.sleep(0.2)
            days = 3
            if symbol not in list(self.dataframes.keys()):
                days = 30
            start = datetime.datetime.now() - datetime.timedelta(days=days)
            end = datetime.datetime.now()
            interval = '1'
            candleRes = await self.shoonya_intradayhist(session, exch, instrument, start, end, interval)
            
            if candleRes:
                df = pd.DataFrame(candleRes)
                if not df.empty:
                    df['date'] = df['time']
                    df['open'] = df['into'].astype(float)
                    df['high'] = df['inth'].astype(float)
                    df['close'] = df['intc'].astype(float)
                    df['low'] = df['intl'].astype(float)
                    df['volume'] = df['intv'].astype(int)
                    df1m = df[['date', 'open', 'high', 'low', 'close', 'volume', 'time']]
                    
                    df1m['date'] = pd.to_datetime(df1m['time'], format='%d-%m-%Y %H:%M:%S')
                    df1m['sqlite_timestamp'] = df1m['date'].apply(lambda x: x.strftime('%Y-%m-%d %H:%M:%S'))
                    df1m = df1m.iloc[::-1]
                    self.lastupdate = df1m['time'].iloc[-1]
                    df1m['symbol'] = symbol
                    
                    if symbol not in list(self.dataframes.keys()):
                        df1m = df1m.reset_index(drop=True)
                        self.dataframes[symbol] = df1m
                    else:
                        tdf = self.dataframes[symbol].copy()
                        self.dataframes[symbol] = pd.concat([df1m, tdf]).drop_duplicates(subset='time').sort_values(by='date', ascending=True).reset_index(drop=True)
                    return symbol, pd.DataFrame()
            else:
                print(f'No data returned for {symbol}')
                return symbol, pd.DataFrame()
        except Exception as e:
            print(f'Error in {row["TradingSymbol"]}: {str(e)}')
            return row['TradingSymbol'], pd.DataFrame()

    async def shoonya_asynCall(self):
        async with aiohttp.ClientSession() as session:
            tasks = [self.shoonya_process_row(session, row) for _, row in self.nsestocksunfil.iterrows()]
            symDataMap = await asyncio.gather(*tasks)
            return symDataMap    

    async def shoonya_main(self):
        start_time = datetime.datetime.now()
        output = await self.shoonya_asynCall()
        end_time = datetime.datetime.now()
        print("Time taken:", end_time - start_time)

        #print(list(self.dataframes.keys()))
        #for i in output:
        #print(i[1])



    # Asynchronous function to fetch historical data
    async def getHistIntraDayDataAsync(self,session, instrument):
        end_date = datetime.datetime.now().strftime('%Y-%m-%d')
        start_date = (datetime.datetime.now() - datetime.timedelta(days=30)).strftime('%Y-%m-%d')

        instrument = urllib.parse.quote(instrument)
        url = f'https://api-v2.upstox.com/historical-candle/{instrument}/1minute/{end_date}/{start_date}'
        headers = {'accept': 'application/json', 'Api-Version': '2.0'}
        async with session.get(url, headers=headers) as response:
            return await response.json()

    # Asynchronous function to fetch intraday data
    async def getIntraDayDataAsync(self,session, instrument):
        instrument = urllib.parse.quote(instrument)
        url = f'https://api-v2.upstox.com/historical-candle/intraday/{instrument}/1minute'
        headers = {'accept': 'application/json', 'Api-Version': '2.0'}
        async with session.get(url, headers=headers) as response:
            return await response.json()

    # Process each row asynchronously
    async def process_row(self,session, row):
        try:
            symbol = row['tradingsymbol']
            instrument = row['instrument_key']

            # Fetch historical data if not present or insufficient
            if symbol not in list(self.dataframe1.keys()) or len(self.dataframe1[symbol]) < 5:
                hist_data = await self.getHistIntraDayDataAsync(session, instrument)
                self.dataframe1[symbol] = pd.DataFrame(
                    hist_data['data']['candles'],
                    columns=['time', 'open', 'high', 'low', 'close', 'volume', 'None']
                )
                #print(f'{symbol}: {len(hist_data["data"]["candles"])} candles fetched')

            # Fetch intraday data
            intra_data = await self.getIntraDayDataAsync(session, instrument)
            if len(intra_data['data']['candles']) > 5:
                self.dataframe2[symbol]=pd.DataFrame(
                    intra_data['data']['candles'],
                    columns=['time', 'open', 'high', 'low', 'close', 'volume', 'None']
                )
                #self.dataframe2[symbol]
                return symbol, pd.DataFrame(
                    intra_data['data']['candles'],
                    columns=['time', 'open', 'high', 'low', 'close', 'volume', 'None']
                )
            else:
                return symbol, pd.DataFrame()
        except Exception as e:
            print(f'Error in {row["tradingsymbol"]}: {str(e)}')
            return None  # Ensure task returns something valid

    # Main async function to manage all tasks
    async def asynCall(self):
        async with aiohttp.ClientSession() as session:
            #print('&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&      test1 &&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&&')
            #print(self.upstoxtok_symbols.keys())
            #print('###############################         test2             #############################')
            tasks = [self.process_row(session, {'tradingsymbol': symbol, 'instrument_key': instrument}) for symbol, instrument in self.upstoxtok_symbols.items()]
            symDataList = await asyncio.gather(*tasks, return_exceptions=True)

            # Filter out failed tasks and None results
            symDataMap = {
                symbol: df for result in symDataList 
                if result is not None and isinstance(result, tuple) 
                for symbol, df in [result] if not df.empty
            }
            #print(symDataMap)
            return symDataMap
    async def main(self):
        start_time = datetime.datetime.now()
        output = await self.asynCall()
        end_time = datetime.datetime.now()
        print("Time taken:", end_time - start_time)
    def equityhisrun(self):
        try:
            asyncio.run(self.main())
        except:
            pass

        while True:
            try:
                if (self.testmode) or ((datetime.datetime.today().weekday() < self.marketdays) and datetime.time(8,59) < datetime.datetime.now().time() and datetime.time(15,28) > datetime.datetime.now().time()):
                    # Check if it's been more than 2 minutes since the last update
                    #if (self.testmode) or pd.to_datetime(datetime.datetime.now()) > (pd.to_datetime(self.lastupdate,format='%d-%m-%Y %H:%M:%S') + pd.to_timedelta(2, unit='minute')):
                        
                    asyncio.run(self.asynCall())
                    time.sleep(15)
            except Exception as e:
                print(f'Error: {e}')
            finally:
                time.sleep(30)
    def first_day_of_week(self,date):
        return date + datetime.timedelta(days = -date.weekday())
    def intradaybuysellNse(self):

        import time
        symbols={'NIFTY':'NIFTY 50','BANKNIFTY':'NIFTY BANK','FINNIFTY':'NIFTY FINANCIAL SERVICES'}
        fibos={}
        reset=True
        while reset:
            
            leng=len(symbols.keys())
            lene=0
            for i in symbols:
                symbol=symbols[i]

                lene=0
                #try:
                if datetime.time(9,9) <datetime.datetime.now().time():
                    cookies = {

                    }

                    headers = {
                        'authority': 'www.nseindia.com',
                        'accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7',
                        'accept-language': 'en-US,en;q=0.9',
                        'sec-ch-ua': '"Not/A)Brand";v="99", "Opera GX";v="101", "Chromium";v="115"',
                        'sec-ch-ua-mobile': '?0',
                        'sec-ch-ua-platform': '"Windows"',
                        'sec-fetch-dest': 'document',
                        'sec-fetch-mode': 'navigate',
                        'sec-fetch-site': 'none',
                        'sec-fetch-user': '?1',
                        'upgrade-insecure-requests': '1',
                        'user-agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/115.0.0.0 Safari/537.36 OPR/101.0.0.0',
                    }
                    
                    # initialize a session
                    session = requests.Session()
                    
                    # send a get request to the server
                    response = session.get('https://www.nseindia.com/',cookies=cookies,
                    headers=headers,)
                    maincookie=(session.cookies.get_dict())

                    reset=True
                    lene=lene+1
                    headers = {
                        'accept': 'application/json, text/javascript, */*; q=0.01',
                        'accept-language': 'en-GB,en-US;q=0.9,en;q=0.8',
                        # 'cookie': 'defaultLang=en; _ga=GA1.1.1508789928.1732076056; AKA_A2=A; ak_bmsc=B7A0EAF535837DC409FF807E14F64CD9~000000000000000000000000000000~YAAQRV06FwS62C2TAQAAgpt0axl4CS6Ll36jnBqCH9UR+fEVqsW0v8dS07rTKfTKgfPPb9MclO+2EVe6KoEPdrDeE4Dk4Indu0q9eI2nW+xdOYMGjIpa+xSjzKKNsrc90dwTYPs1yrHeLk4O4C29h/Fz2C4duPhw/sIYWRU2gQGew+LlmWAfRTAiEptSCWNki/Pi10HUR8setVXuYRd3zDy6MN+TVIQutVfEc12npF2hrDSD05tfx+nFXD6KHNIG9LTS872aWJk8OaJig4PZHGc6bg8kZFDZFcfuywgmMtf4WAEqyw6KEt49JmwnTLS8hFoAYpxtQ+7YTXQVMGycN7Qwlejrc43LHiJ9rbEqmf8VW8l9ytJmbmAh1R2eGFqoV6CktwxLEVKNf642NmrtCHn+RZdiDAWJgB+lE2SaUcDyqYM3XkYjgkmq2BnOFQiDIqVReb2y2ItkiR87xoI=; nsit=ndhk5XycgXg61xeA1B7KsiF3; nseappid=eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJhcGkubnNlIiwiYXVkIjoiYXBpLm5zZSIsImlhdCI6MTczMjY3NDY1MiwiZXhwIjoxNzMyNjgxODUyfQ.d_hYV7gfuaRQyIbuUPkTtAdFBpkFTCiN8wokL-QWrJU; bm_sz=40023918AB5EC07E3CFAE90858B7198F~YAAQRV06Fym72C2TAQAADQl1axlOIOzuR794Z2sxN1mZZodLX/XfHyjNNU9V8o5RUthvi5RvUdKjOXnc43KxlEeS5gcCWeMUl15go1JoEb/0FK3uKxXsWpXVAXvUDk54uED+UMtPrG+iBL9vkNW6pQidRxwD3W6XDjdqlHj7/bblaLm+iCRooBHFdDygNmSxD81pqF2XqTRh3k6e2UfGexXXhhvMXqun3fUuzq7hqgB46CM4cpMRaDeo8RUUEK0ACyrnRNl18Qu3pcTtEEz5GbYjyfQmNBi6ilCXbz3XeS9/T2Zoz/xBr4xq4nd8BtWC112znAcByTSePrbLPsixJRVKv01hik2JpLN8mVw/0ap51ihZAPkLpqbBtnsbb6CJc3siGL2Kwt4Sty8Ph9OeUFlPhCc=~4343349~3486773; _abck=9D2DDA9D60073B8E2F1BFC764AA2CBDF~0~YAAQRV06FzO72C2TAQAALQx1awwjUNNcecZM4enYd9N9mWIBBJGc4vBFg7wfgIyVSmbfY+29aqZAQ+SCGCEtQFqUCljSWHBXfN55AIYAKEqjcoMULvfoNNyhIe7Xw/LREazJCpBTGIZC0YgGN5PKS/EvTj0OL1GEU+1wAjPwWqQIphvERr0zm7OIuzoGgoi8BhXpSm9bM8PjrsFQOpwVNfFcdkrd9NsF46pZ2l61iAyGDwuBvaonY8T61u+lyCFciiWhGuui6nP5Q4WpidrNeJABFmIeZLgJzQAutbGOEX5VWjLisx1ve+iVr3bmQAWIRv5snB3o6PypTn4zrlRvReqJn73vP3k2eH9KrSol6Xxv+QPLdvmqOxoWhmBIgAtNIVTBKdCkeD226RprBVOo/kLQEgLs9my4VDVysZJRIWv1JodSR2Xo+vTkZ1cbE3sIjdiC/4KrVh/Gn7O5caVjuzfu90BxjZ3WOsrKLbS/wGmiXDM=~-1~-1~-1; _ga_87M7PJ3R97=GS1.1.1732674621.7.1.1732674652.29.0.0; _ga_WM2NSQKJEK=GS1.1.1732674621.7.1.1732674652.0.0.0; bm_sv=D82272EC06F182CAB07EA09F769D1DEC~YAAQRV06F1a72C2TAQAAGBB1axnCwj1B9Je6Cqxk10qIRCoZR0QoeOj6xhDbptXt9vnyERaJ0lSred5imOTRkpe+yj2k0u+EFt6o+2Cf7LpfEiXLRvdHoZKSm3++Zojq44sCGLdQmM8qz0FQG4BiVU+GXPU0XncITK1ZvFsGWSCw8oL9U5mtMMm4T1sLl/HCvL3QLyTqUYPT6Hhh+JXm0g2I07DrdssiadT4jEQInPOnmFZRwCP5WZQzi4xfNIGrFBM=~1',
                        'priority': 'u=1, i',
                        'referer': 'https://www.nseindia.com/',
                        'sec-ch-ua': '"Chromium";v="128", "Not;A=Brand";v="24", "Opera";v="114"',
                        'sec-ch-ua-mobile': '?0',
                        'sec-ch-ua-platform': '"Windows"',
                        'sec-fetch-dest': 'empty',
                        'sec-fetch-mode': 'cors',
                        'sec-fetch-site': 'same-origin',
                        'user-agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36 OPR/114.0.0.0',
                        'x-requested-with': 'XMLHttpRequest',
                    }
                    
                    params = {
                        'index': symbol,
                        'indices': 'true',
                    }
                    
                    response = requests.get('https://www.nseindia.com/api/chart-databyindex-dynamic', params=params, cookies=maincookie, headers=headers)
                    
                    
                    odf = pd.DataFrame(response.json()['grapthData'], columns=["timestamp", "value", "type"])
                    
                    # Convert timestamp to datetime
                    odf["datetime"] = pd.to_datetime(odf["timestamp"], unit="ms")
                    odf['time'] = odf['datetime'].dt.time
                    odf['date'] = odf['datetime'].dt.date
                    odf['time_'] = odf['datetime'].dt.time.astype(str)
                    
                    if '09:08:00' in list(odf['time_']) and datetime.date.today() == odf['date'].iloc[-1]:
                        weekopen = odf[odf['time_'] == '09:08:00'].iloc[-1]['value']
                        print(weekopen)
                        previous_open=weekopen
                        todayopen=48760.00
                        #time.sleep(5)
                        sqCal = math.sqrt(previous_open)

                        Bsl=(sqCal-0.0625)*(sqCal-0.0625)
                        Bat=(sqCal+0.125)*(sqCal+0.125)
                        Bt1=(sqCal+0.25)*(sqCal+0.25)
                        Bt2=(sqCal+0.5)*(sqCal+0.5)
                        Bt3=(sqCal+0.75)*(sqCal+0.75)
                        Bt4=(sqCal+1)*(sqCal+1)
                        Bt5=(sqCal+1.25)*(sqCal+1.25)
                        Bt6=(sqCal+1.5)*(sqCal+1.5)
                        Bt7=(sqCal+1.75)*(sqCal+1.75)
                        Bt8=(sqCal+2)*(sqCal+2)

                        Ssl=(sqCal+0.0625)*(sqCal+0.0625)
                        Sat=(sqCal-0.125)*(sqCal-0.125)
                        St1=(sqCal-0.25)*(sqCal-0.25)
                        St2=(sqCal-0.5)*(sqCal-0.5)
                        St3=(sqCal-0.75)*(sqCal-0.75)
                        St4=(sqCal-1)*(sqCal-1)
                        St5=(sqCal-1.25)*(sqCal-1.25)
                        St6=(sqCal-1.5)*(sqCal-1.5)
                        St7=(sqCal-1.75)*(sqCal-1.75)
                        St8=(sqCal-2)*(sqCal-2)
                        #st.write(previous_open)
                        df=pd.DataFrame([['SL','Entry','TP1','TP2','TP3','TP4','TP5','TP6','TP7','TP8'],[Bsl,Bat,Bt1,Bt2,Bt3,Bt4,Bt5,Bt6,Bt7,Bt8],[Ssl,Sat,St1,St2,St3,St4,St5,St6,St7,St8]])#,columns=['Decision','Buy','Sell'])
                        df=df.T
                        df.columns=['Decision','Buy','Sell']
                        #fibos[i]=ldf
                        self.intradayganangle[i]=df
            if ('BANKNIFTY' in list(self.intradayganangle.keys())) and ('NIFTY' in list(self.intradayganangle.keys())):
                if (not self.intradayganangle['BANKNIFTY'].empty) and (not self.intradayganangle['NIFTY'].empty):
                    reset=False
                    break
                print('intradaybuysellNse run')
            else:
                #print('intradaybuysellNse stop Jamuna Palace')
                time.sleep(5)
                #except:
                #st.write('Please Enter Open Price')
                #continue
                #pass

                

            
    def fiboNse(self):

        import time
        symbols={'NIFTY':'NIFTY 50','BANKNIFTY':'NIFTY BANK','FINNIFTY':'NIFTY FINANCIAL SERVICES'}
        fibos={}
        reset=True
        while reset:
            time.sleep(60)
            leng=len(symbols.keys())
            lene=0
            for i in symbols:
                symbol=symbols[i]
                import numpy as np
                import math
                import requests
                import datetime
                
                cookies = {
                
                }
                
                headers = {
                'authority': 'www.nseindia.com',
                'accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7',
                'accept-language': 'en-US,en;q=0.9',
                'sec-ch-ua': '"Not/A)Brand";v="99", "Opera GX";v="101", "Chromium";v="115"',
                'sec-ch-ua-mobile': '?0',
                'sec-ch-ua-platform': '"Windows"',
                'sec-fetch-dest': 'document',
                'sec-fetch-mode': 'navigate',
                'sec-fetch-site': 'none',
                'sec-fetch-user': '?1',
                'upgrade-insecure-requests': '1',
                'user-agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/115.0.0.0 Safari/537.36 OPR/101.0.0.0',
                }
                
                # initialize a session
                session = requests.Session()
                
                # send a get request to the server
                response = session.get('https://www.nseindia.com/',cookies=cookies,
                headers=headers,)
                maincookie=(session.cookies.get_dict())
                
                
                headers = {
                    'accept': '*/*',
                    'accept-language': 'en-GB,en-US;q=0.9,en;q=0.8',
                    # 'cookie': 'defaultLang=en; _ga=GA1.1.1508789928.1732076056; nsit=zI7bngcZ60Ysts_D11FCE9QE; nseappid=eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJhcGkubnNlIiwiYXVkIjoiYXBpLm5zZSIsImlhdCI6MTczMjYwNTAwOSwiZXhwIjoxNzMyNjEyMjA5fQ.nRIw0afB6cRcTzyuVgrRY4Iq9JiC43XowsqVSQExoVc; AKA_A2=A; bm_sz=5A7F6E9899D23D53BCCA344399EDE623~YAAQRF06F4fK7z6TAQAAIGBOZxm+/FWuqM7I+zVT78JoZc8r13RTVs87Mvm8pr2LhSe7XrwAfeWl4ox3F7qTZ3vNMzJMDtjV9nRwjrIue/jx84d9rhxyHmWaZkjAFo4yVM0/vcPmKg+LmJYnyguQuCeWAz14JBjfT6dpB8jRmUhae1fPpLzckEUs4OYWz8XKIXEQpjqHck22783EK8nU9xv9ES/q87syYceYNbGUMfl+jr7nqSjFDS9uA7IEQOA96dNCCxk5y9NeTPwSYcuoSa7TA9kK/kqjrzIbuzCyWj3XEaT9kXqaUe2SagJRMXP6LQ32CvgBCIiVJ5GEipPeFkEjLsg3FW/TKboUmSsnrX8VYk/ftdhBVcIx4ZrJZIal2t/dYIZY49SYrN9mkQ==~4276789~4342327; _ga_87M7PJ3R97=GS1.1.1732605010.5.1.1732605011.59.0.0; _ga_WM2NSQKJEK=GS1.1.1732605011.5.0.1732605011.0.0.0; ak_bmsc=501CD0E7A9B11B26693B817461709F40~000000000000000000000000000000~YAAQRF06F8fK7z6TAQAAiWpOZxkOVSrb3FjC5N5oMfqiOhiDDNH4Srkr8z537meQUAVo4hhJcj288yPF4Kfyt6TqDmkNn9e/zILGjjFECuTAWCjQxPi+M0vKFJfT7hbI+DrmUXV1YnQOQ2c0u0ihynL4BEupMnhZqeNdRpBfkjWlrApvu0pZGU3tOT3K3eRnDiTmZQhv18hjpkHcGf+xVmoVNczoEGWSfLReVqvIvqUfl2PuK2Q0wk7qGE60IC2RvnNRlgNNnrVLwpF5J0DBxi4n1W+YQ8thSzwIXLoM8oAHFlGcxR7HpgO3xnRREsz98IyqZeph0HkW4m+Ko4fOosv+mS/oCxdojQmqrEZGEtCO6h4eqyeNtGgFc98Ix/+q0VqzGtUP0CgeTbzRLp2GEbIeRzOsT6SgL0NJ4J/z3drvY8pfZ/1viM7KNxxXQGu5zD/29Hujvd/FksznHFk=; _abck=9D2DDA9D60073B8E2F1BFC764AA2CBDF~0~YAAQRF06F/Y/8D6TAQAAsOVhZwwA5qevtjeUS7z7KlScvkrStyM7JCDuRhvgqfz2ax+N93Esx/rTv2200N1OUX0QGcbLDPit951lFK7Ba29OfE6+3KtV3hBo5LTTcvYnqKqf0WrjVJpHRKuSjcgGGumF0z60VaTWisKINyBvhTG0aPlBNpaS6Ui0kup3xNkZkjXF5LOR5zjrPfo9xh/wGj6mFrLJXSu1xhg/4RxaPefkapE/Kjd1LCtW0Yzop5/U7oJKl5P0/XvkX9QHq3IIElmh03k0T5zoQeKhM8lNzpfMjQYRLQQA9eRJ0T120++/Y7RJxpBUcCXoUkjZYglP6HsiA4RDW7W7aPJyr0EuLcn4UHEX3/5/utzXDF/F+0ILR9qkyhu6mIex+7LdGL6WuOFKjnHZiNp08sN8lGV8ocwuQXBX0CH5HyRPgVmv3iV3FxvtQr0dv3yYZJH1gj6Iz1+Va4lVJB8CLG4VqcXRrgLj61g=~-1~-1~-1; bm_sv=6297538A1D52121CA51D4BAFE9D06E96~YAAQRF06F+V18D6TAQAAkMxoZxlFCHB0AcKKXuqDgs4pcNo37nl3ybn2wnSZyb2GnrqADGeSm2KocZ1yoKyv9pFjE/7XNmH18b4wmRBjafjIYXvXT0jP9uTzEBf6sZO6FGP3X+iJuq4CCn/0BsFzE0MN46dQQST0o+UuJRlTj3PKMQx/wicHGyfw5huZCA0yyMe0JNZWMr9eg5TREn8q0il15VJMcdTswbmK3v56/7R7MeLwcEaf85/Wd19w+IlbAOYmXA==~1',
                    'priority': 'u=1, i',
                    'referer': 'https://www.nseindia.com/reports-indices-historical-index-data',
                    'sec-ch-ua': '"Chromium";v="128", "Not;A=Brand";v="24", "Opera";v="114"',
                    'sec-ch-ua-mobile': '?0',
                    'sec-ch-ua-platform': '"Windows"',
                    'sec-fetch-dest': 'empty',
                    'sec-fetch-mode': 'cors',
                    'sec-fetch-site': 'same-origin',
                    'user-agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36 OPR/114.0.0.0',
                }
                
                params = {
                    'indexType': symbol,
                    'from':(datetime.datetime.now()-datetime.timedelta(days=360)).strftime('%d-%m-%Y') ,
                    'to': datetime.datetime.now().strftime('%d-%m-%Y'),
                }
                
                response = requests.get('https://www.nseindia.com/api/historical/indicesHistory', params=params,cookies=maincookie, headers=headers)
                
                #print(response.json()['data']['indexCloseOnlineRecords'])
                import pandas as pd
                # Converting to a DataFrame
                df = pd.DataFrame(response.json()['data']['indexCloseOnlineRecords'])
                
                # Renaming columns to match OHLC format
                ohlc_df = df.rename(
                    columns={
                        "EOD_OPEN_INDEX_VAL": "Open",
                        "EOD_HIGH_INDEX_VAL": "High",
                        "EOD_LOW_INDEX_VAL": "Low",
                        "EOD_CLOSE_INDEX_VAL": "Close",
                        "EOD_TIMESTAMP": "Date"
                    }
                )[["Date", "Open", "High", "Low", "Close"]]  # Selecting relevant columns
                
                ohlc_df['Date']=pd.to_datetime(ohlc_df['Date'], format='%d-%b-%Y')
                #print(ohlc_df)
                ohlc_df['Date'] = pd.to_datetime(ohlc_df['Date'], format='%d-%b-%Y')
                ohlc_df['Date_'] = ohlc_df['Date']
                
                # Set Date column as index
                ohlc_df.set_index('Date', inplace=True)
                
                
                
                # Get today's date
                today = datetime.datetime.today()
                
                # Calculate the days until Sunday (0 is Monday, 6 is Sunday)
                days_until_sunday = (6 - today.weekday()) % 7
                
                # Get this week's Sunday
                this_week_sunday = today + datetime.timedelta(days=days_until_sunday) -datetime.timedelta(days=7)
                #print("This week's Sunday:", this_week_sunday.strftime("%Y-%m-%d"))
                
                weekcheck=ohlc_df[ohlc_df['Date_']>this_week_sunday]
                if len(weekcheck)>0:
                    weekopen=weekcheck['Open'].iloc[0]
                    reset=False
                else:
                    time.sleep(2)
                    print('Time not arrived ')
                    if datetime.time(9,9) <datetime.datetime.now().time():

                        reset=True
                        lene=lene+1
                        headers = {
                            'accept': 'application/json, text/javascript, */*; q=0.01',
                            'accept-language': 'en-GB,en-US;q=0.9,en;q=0.8',
                            # 'cookie': 'defaultLang=en; _ga=GA1.1.1508789928.1732076056; AKA_A2=A; ak_bmsc=B7A0EAF535837DC409FF807E14F64CD9~000000000000000000000000000000~YAAQRV06FwS62C2TAQAAgpt0axl4CS6Ll36jnBqCH9UR+fEVqsW0v8dS07rTKfTKgfPPb9MclO+2EVe6KoEPdrDeE4Dk4Indu0q9eI2nW+xdOYMGjIpa+xSjzKKNsrc90dwTYPs1yrHeLk4O4C29h/Fz2C4duPhw/sIYWRU2gQGew+LlmWAfRTAiEptSCWNki/Pi10HUR8setVXuYRd3zDy6MN+TVIQutVfEc12npF2hrDSD05tfx+nFXD6KHNIG9LTS872aWJk8OaJig4PZHGc6bg8kZFDZFcfuywgmMtf4WAEqyw6KEt49JmwnTLS8hFoAYpxtQ+7YTXQVMGycN7Qwlejrc43LHiJ9rbEqmf8VW8l9ytJmbmAh1R2eGFqoV6CktwxLEVKNf642NmrtCHn+RZdiDAWJgB+lE2SaUcDyqYM3XkYjgkmq2BnOFQiDIqVReb2y2ItkiR87xoI=; nsit=ndhk5XycgXg61xeA1B7KsiF3; nseappid=eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJhcGkubnNlIiwiYXVkIjoiYXBpLm5zZSIsImlhdCI6MTczMjY3NDY1MiwiZXhwIjoxNzMyNjgxODUyfQ.d_hYV7gfuaRQyIbuUPkTtAdFBpkFTCiN8wokL-QWrJU; bm_sz=40023918AB5EC07E3CFAE90858B7198F~YAAQRV06Fym72C2TAQAADQl1axlOIOzuR794Z2sxN1mZZodLX/XfHyjNNU9V8o5RUthvi5RvUdKjOXnc43KxlEeS5gcCWeMUl15go1JoEb/0FK3uKxXsWpXVAXvUDk54uED+UMtPrG+iBL9vkNW6pQidRxwD3W6XDjdqlHj7/bblaLm+iCRooBHFdDygNmSxD81pqF2XqTRh3k6e2UfGexXXhhvMXqun3fUuzq7hqgB46CM4cpMRaDeo8RUUEK0ACyrnRNl18Qu3pcTtEEz5GbYjyfQmNBi6ilCXbz3XeS9/T2Zoz/xBr4xq4nd8BtWC112znAcByTSePrbLPsixJRVKv01hik2JpLN8mVw/0ap51ihZAPkLpqbBtnsbb6CJc3siGL2Kwt4Sty8Ph9OeUFlPhCc=~4343349~3486773; _abck=9D2DDA9D60073B8E2F1BFC764AA2CBDF~0~YAAQRV06FzO72C2TAQAALQx1awwjUNNcecZM4enYd9N9mWIBBJGc4vBFg7wfgIyVSmbfY+29aqZAQ+SCGCEtQFqUCljSWHBXfN55AIYAKEqjcoMULvfoNNyhIe7Xw/LREazJCpBTGIZC0YgGN5PKS/EvTj0OL1GEU+1wAjPwWqQIphvERr0zm7OIuzoGgoi8BhXpSm9bM8PjrsFQOpwVNfFcdkrd9NsF46pZ2l61iAyGDwuBvaonY8T61u+lyCFciiWhGuui6nP5Q4WpidrNeJABFmIeZLgJzQAutbGOEX5VWjLisx1ve+iVr3bmQAWIRv5snB3o6PypTn4zrlRvReqJn73vP3k2eH9KrSol6Xxv+QPLdvmqOxoWhmBIgAtNIVTBKdCkeD226RprBVOo/kLQEgLs9my4VDVysZJRIWv1JodSR2Xo+vTkZ1cbE3sIjdiC/4KrVh/Gn7O5caVjuzfu90BxjZ3WOsrKLbS/wGmiXDM=~-1~-1~-1; _ga_87M7PJ3R97=GS1.1.1732674621.7.1.1732674652.29.0.0; _ga_WM2NSQKJEK=GS1.1.1732674621.7.1.1732674652.0.0.0; bm_sv=D82272EC06F182CAB07EA09F769D1DEC~YAAQRV06F1a72C2TAQAAGBB1axnCwj1B9Je6Cqxk10qIRCoZR0QoeOj6xhDbptXt9vnyERaJ0lSred5imOTRkpe+yj2k0u+EFt6o+2Cf7LpfEiXLRvdHoZKSm3++Zojq44sCGLdQmM8qz0FQG4BiVU+GXPU0XncITK1ZvFsGWSCw8oL9U5mtMMm4T1sLl/HCvL3QLyTqUYPT6Hhh+JXm0g2I07DrdssiadT4jEQInPOnmFZRwCP5WZQzi4xfNIGrFBM=~1',
                            'priority': 'u=1, i',
                            'referer': 'https://www.nseindia.com/',
                            'sec-ch-ua': '"Chromium";v="128", "Not;A=Brand";v="24", "Opera";v="114"',
                            'sec-ch-ua-mobile': '?0',
                            'sec-ch-ua-platform': '"Windows"',
                            'sec-fetch-dest': 'empty',
                            'sec-fetch-mode': 'cors',
                            'sec-fetch-site': 'same-origin',
                            'user-agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36 OPR/114.0.0.0',
                            'x-requested-with': 'XMLHttpRequest',
                        }
                        
                        params = {
                            'index': symbol,
                            'indices': 'true',
                        }
                        
                        response = requests.get('https://www.nseindia.com/api/chart-databyindex-dynamic', params=params, cookies=maincookie, headers=headers)
                        
                        
                        odf = pd.DataFrame(response.json()['grapthData'], columns=["timestamp", "value", "type"])
                        
                        # Convert timestamp to datetime
                        odf["datetime"] = pd.to_datetime(odf["timestamp"], unit="ms")
                        odf['time'] = odf['datetime'].dt.time
                        odf['date'] = odf['datetime'].dt.date
                        odf['time_'] = odf['datetime'].dt.time.astype(str)
                        
                        if '09:08:00' in list(odf['time_']) and datetime.date.today() == odf['date'].iloc[-1]:
                            weekopen = odf[odf['time_'] == '09:08:00'].iloc[-1]['value']
                            print(weekopen)
                    else:
                        continue

                lastclose=weekopen
                df=ohlc_df[ohlc_df['Date_']<this_week_sunday]
                df['Close'].iloc[-1]=weekopen
                print(df)
                
                df['normalizeClose']=np.log(df['Close'])-np.log(df['Open'])
                df['normalizeClose']=df['normalizeClose'].apply(lambda x: format(x, '.12f'))
                df['normalizeClose']=df['normalizeClose'].astype(float)
                
                df['normalizeHigh']=np.log(df['High'])-np.log(df['Open'])
                df['normalizeHigh']=df['normalizeHigh'].apply(lambda x: format(x, '.12f'))
                df['normalizeHigh']=df['normalizeHigh'].astype(float)
                
                
                df['normalizeLow']=np.log(df['Low'])-np.log(df['Open'])
                df['normalizeLow']=df['normalizeLow'].apply(lambda x: format(x, '.12f'))
                df['normalizeLow']=df['normalizeLow'].astype(float)
                
                df['normalizeOpen']=np.log(df['Open'])-np.log(df['Close'].shift(1))
                df['normalizeOpen']=df['normalizeOpen'].apply(lambda x: format(x, '.12f'))
                df['normalizeOpen']=df['normalizeOpen'].astype(float)
                df=df.dropna()
                df['o+c']=df['normalizeOpen']+df['normalizeClose']
                df=df.iloc[-9:]
                #st.dataframe(df)
                o_pl_c=df['o+c'].mean()
                df['ooo_o+c']=(df['o+c']-o_pl_c)**2
                
                
                sqs=df['ooo_o+c'].mean()
                volality=math.sqrt(sqs)
                volality_100=math.sqrt(sqs)*100
                volality_365=volality_100*math.sqrt(365)
                
                hpricerange=(lastclose*volality_365/100*(math.sqrt(7)))/math.sqrt(365)
                
                
                df['H(h-c)+L(L-C)']=df['normalizeHigh']*(df['normalizeHigh']-df['normalizeClose'])+df['normalizeLow']*(df['normalizeLow']-df['normalizeClose'])
                hhcllc=df['H(h-c)+L(L-C)'].mean()
                hhcllc_avg=math.sqrt(hhcllc)
                hhcllc_avg_100=hhcllc_avg*100
                hhcllc_avg_100_365=hhcllc_avg_100*math.sqrt(365)
                lpricerange=(lastclose*hhcllc_avg_100_365/100*(math.sqrt(7)))/math.sqrt(365)
                #st.dataframe(df)
                fibs=[0.236,0.382,0.5,0.618,0.786,0.888,1,1.236,1.272,1.618]
                ldf=pd.DataFrame()
                ldf['ratios']=fibs
                ldf.index=ldf['ratios']
                ldf['Drift']=ldf['ratios']*lpricerange
                ldf['Buy']=ldf['Drift']+lastclose
                ldf['Sell']=lastclose-ldf['Drift']
                
                hdf=pd.DataFrame()
                hdf['ratios']=fibs
                hdf.index=hdf['ratios']
                hdf['Drift']=hdf['ratios']*hpricerange
                
                hdf['Buy']=hdf['Drift']+lastclose
                hdf['Sell']=lastclose-hdf['Drift']
                
                #st.dataframe(df1)
                lowpricerange=round(lpricerange)
                
                ldf = ldf.drop(columns=['Drift'])
                ldf = ldf.drop(columns=['ratios'])
                print(ldf)
                fibos[i]=ldf
                if lene==leng:
                    reset=False
                else:
                    time.sleep(3)
        for i in fibos:
            self.fibos[i]=fibos[i]
            D={}
            for ratio, values in self.fibos[i].T.to_dict().items():
                D[f"B{ratio}"] = values["Buy"]
                D[f"S{ratio}"] = values["Sell"]
            print(D)
            self.fibosD[i]=D


    def equitydayhist(self):
        starttime122=datetime.datetime.now()
        headers = {
            'Content-Type': 'application/json',
            'Accept': 'application/json'}
        requestBody = {"userId": "DR45745","password": "King@4963","yob": "1999"}
        r = requests.post('https://api.stocknote.com/login', data=json.dumps(requestBody), headers=headers)
        r.raise_for_status()
        self.session_token = r.json()['sessionToken']

        headers = {
          'Accept': 'application/json',
          'x-session-token': self.session_token
        }
        j=0
        self.stocks.sort(reverse=False)
        while j<1:
            for i in self.stocks:
                if i not in self.samk:
                    try:
                        r = requests.get('https://api.stocknote.com/history/candleData', params={
                          'symbolName': i,  'fromDate': '2021-01-01'
                        }, headers = headers)
                        print(i)

                        self.samk[i]= (r.json()['historicalCandleData'])
                        jj=pd.DataFrame(self.samk[i])
                        print(jj)
                        jj['datetime'] = jj['date']#pd.to_datetime(df['time'])
                        jj['open'] = jj['open'].astype(float)
                        jj['high'] = jj['high'].astype(float)
                        jj['close'] = jj['close'].astype(float)
                        jj['low'] = jj['low'].astype(float)
                        jj['prevclose'] =jj['close'].shift(1) 
                        jj['volume'] = jj['volume'].astype(float)
                        jj['date']=pd.to_datetime(jj['date'])#.dt.date
                        jj['symbol']=i
                        self.samk[i]=jj
                    except:
                        pass
            j=j+1
            print(datetime.datetime.now())
            print(time.time())
        print(self.samk.keys())

        for i in self.samk:
            df=self.samk[i]
            lastddate=df['date'].iloc[-1]
            break
        midtime122=datetime.datetime.now()

        for i in self.samk:
            try:
                df=durbtrade_bbw(self.samk[i])
                df=nubia_indicator(df)
                df['Comb1']=np.where(((df['ma1_trend']==0) & (df['result']==0)) & ((df['ma2_trend']==0)|(df['ma3_trend']==0)|(df['ma4_trend']==0)),0,np.where(((df['ma1_trend']==1) & (df['result']==0)) & ((df['ma2_trend']==1)|(df['ma3_trend']==1)|(df['ma4_trend']==1)),1,2) )
                
                df['Comb3']=np.where((df['ma1_trend']==0) &(df['ma2_trend']==0) & (df['ma3_trend']==0)& (df['result']==0),0,np.where((df['ma1_trend']==1) &(df['ma2_trend']==1) & (df['ma3_trend']==1) & (df['result']==0)& (df['result'].shift(1)==1),1,2))
                
                df['Comb4']=np.where((df['ma1_trend']==0) &(df['ma2_trend']==0) & (df['ma3_trend']==0)& (df['ma4_trend']==0),0,np.where((df['ma1_trend']==1) &(df['ma2_trend']==1) & (df['ma3_trend']==1)& (df['ma4_trend']==1),1,2))
                df=df[df['Comb1']!=2]
                kdf=df[df['date']==lastddate]#
                if not kdf.empty:
                    self.nurbiatrade[i]=dict(kdf.iloc[-1])#df
            except:
                pass
        #lastddate=df[pd.to_datetime(self.first_day_of_week(datetime.date.today()))>df['date']].iloc[-1]['date']
        print(pd.DataFrame.from_dict(self.nurbiatrade).T)
        endtime122=datetime.datetime.now()
        print('start')
        print(starttime122)
        print('end')
        print(endtime122)
        print('mid')
        print(midtime122)
    def buy(self,trade):
        if trade['entry_id'] not in self.positionsids:
            exch='NFO'
            if trade['trigger_type']=='On Spot' and trade['status']=='opened':
            
                if trade['comparator_type']=='>=':
            
                    if self.prices[trade['symbol']]>=trade['trigger_price']:
                        #self.api.subscribe(self.subscribe_list)
                        if trade['option_type']=='CE':
                            
                            exch='NFO'
                            if trade['symbol']=='CRUDEOIL':
                                exch='MCX'
                            option,optionlot=self.OptionSelect( trade['symbol'], trade['option_type'], trade['strike'])
                            #print(option)
                            if option not in list(self.prices.keys()):
                                self.add_symbol_to_websocket(option)
                            self.add_symbol_to_websocket(option)
                            trade['option']=option
                            pos={'user':str(trade['user']),'time':int(datetime.datetime.now().timestamp()),'entry_id':int(trade['entry_id']),'symbol':trade['symbol'],'entry_price':float(self.prices[trade['symbol']]),'side':trade['option_type'],'tp_1':float(self.prices[trade['symbol']]+trade['tp_1']),
                            'tp_2':float(self.prices[trade['symbol']]+trade['tp_2']),'trail':0,'comparator_type':trade['comparator_type'],'track':trade['trigger_type'], 'tsl':float(self.prices[trade['symbol']]-trade['trail_stoploss']),'sl':float(self.prices[trade['symbol']]-trade['sl']),'status':"open",'pnl':0,'lot':trade['lot'],'initial_lot':trade['lot'],
                            'optionentry':float(self.prices[trade['option']]),'optionexit':float(self.prices[trade['option']]),'optionlot':int(optionlot),
                            'optionname':str(option), 'pnlhalf':0,"decision":"intrade"}
                            if self.real:
                                #ret = self.api.place_order(buy_or_sell='B', product_type='M',
                                #    exchange='NFO', tradingsymbol=trade['option'], 
                                #    quantity=pos['optionlot']*pos['lot'], discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                #    retention='DAY', remarks='my_order_001')
                                z=self.broker_collection.find_one({'user':trade['user']})
                                if z['selectedbroker']=='shoonya':
                                    ret = self.shoonya[trade['user']].place_order(buy_or_sell='B', product_type='M',
                                        exchange=exch, tradingsymbol=trade['optionname'], 
                                        quantity=int(trade['optionlot'])*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                        retention='DAY', remarks='my_order_001')
                                elif z['selectedbroker']=='aliceblue':
                                    instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, pos['optionname'])
                                    ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Buy ,
                                                 instrument = instrument,
                                                 quantity = int(trade['optionlot'])*int(trade['lot']),
                                                 order_type = OrderType.Market,
                                                 product_type =ProductType.Delivery,
                                                 price = 0.0,
                                                 trigger_price = None,
                                                 stop_loss = None,
                                                 square_off = None,
                                                 trailing_sl = None,
                                                 is_amo = False,
                                                 order_tag='order1')
                            self.positions[int(trade['entry_id'])]=pos
                            self.positionsids.append(trade['entry_id'])
                            self.fakeorders[trade['entry_id']]['status']='closed'
                            trade['status']='closed'
                            trade['exittime']=pos['time']
                            j = WebOrder(trade)
                            self.positions_collection.insert_one(pos)
                            self.orders_collection.update_one({'entry_id': trade['entry_id']}, {'$set': j.__dict__})
            
                        elif trade['option_type']=='PE':
                            exch='NFO'
                            if trade['symbol']=='CRUDEOIL':
                                exch='MCX'
                            option,optionlot=self.OptionSelect( trade['symbol'], trade['option_type'], trade['strike'])
                            self.add_symbol_to_websocket(option)
                            print(option)
                            if option not in list(self.prices.keys()):
                                

                                self.add_symbol_to_websocket(option)
                            trade['option']=option
                            pos={'user':str(trade['user']),'time':int(datetime.datetime.now().timestamp()),'entry_id':int(trade['entry_id']),'symbol':trade['symbol'],'entry_price':float(self.prices[trade['symbol']])
                            ,'side':trade['option_type'],'tp_1':float(self.prices[trade['symbol']]-trade['tp_1']),
                            'tp_2':float(self.prices[trade['symbol']]-trade['tp_2']),'trail':int(0),'comparator_type':trade['comparator_type'],'track':trade['trigger_type'], 'tsl':float(self.prices[trade['symbol']]+trade['trail_stoploss']),'sl':float(self.prices[trade['symbol']]+trade['sl']),'status':"open",'pnl':0,'lot':int(trade['lot']),'initial_lot':int(trade['lot']),
                            'optionentry':float(self.prices[trade['option']]),'optionexit':float(self.prices[trade['option']]),'optionlot':int(optionlot),
                            'optionname':str(option), 'pnlhalf':0,"decision":"intrade"}
                            if self.real:
                                z=self.broker_collection.find_one({'user':trade['user']})
                                if z['selectedbroker']=='shoonya':
                                    ret = self.shoonya[trade['user']].place_order(buy_or_sell='B', product_type='M',
                                        exchange=exch, tradingsymbol=trade['optionname'], 
                                        quantity=int(trade['optionlot'])*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                        retention='DAY', remarks='my_order_001')
                                elif z['selectedbroker']=='aliceblue':
                                    instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, pos['optionname'])
                                    ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Buy ,
                                                 instrument = instrument,
                                                 quantity = int(trade['optionlot'])*int(trade['lot']),
                                                 order_type = OrderType.Market,
                                                 product_type =ProductType.Delivery,
                                                 price = 0.0,
                                                 trigger_price = None,
                                                 stop_loss = None,
                                                 square_off = None,
                                                 trailing_sl = None,
                                                 is_amo = False,
                                                 order_tag='order1')
                            self.positions[int(trade['entry_id'])]=pos
                            self.positionsids.append(trade['entry_id'])
                            self.fakeorders[trade['entry_id']]['status']='closed'
                            trade['status']='closed'
                            trade['exittime']=pos['time']
                            j = WebOrder(trade)
                            self.positions_collection.insert_one(pos)
                            self.orders_collection.update_one({'entry_id': trade['entry_id']}, {'$set': j.__dict__})
            
                elif trade['comparator_type']=='<=':
                    #self.api.subscribe(self.subscribe_list)
                    if self.prices[trade['symbol']]<=trade['trigger_price']:
                        if trade['option_type']=='CE':
                            
                            exch='NFO'
                            if trade['symbol']=='CRUDEOIL':
                                exch='MCX'
                            option,optionlot=self.OptionSelect( trade['symbol'], trade['option_type'], trade['strike'])
                            trade['option']=option
                            self.add_symbol_to_websocket(option)
                            print(option)
                            if option not in list(self.prices.keys()):
                                

                                self.add_symbol_to_websocket(option)
                            pos={'user':str(trade['user']),'time':int(datetime.datetime.now().timestamp()),'entry_id':int(trade['entry_id']),'symbol':trade['symbol'],'entry_price':float(self.prices[trade['symbol']]),'side':trade['option_type'],'tp_1':float(self.prices[trade['symbol']]+trade['tp_1']),
                            'tp_2':float(self.prices[trade['symbol']]+trade['tp_2']),'trail':0,'comparator_type':trade['comparator_type'],'track':trade['trigger_type'], 'tsl':float(self.prices[trade['symbol']]-trade['trail_stoploss']),'sl':float(self.prices[trade['symbol']]-trade['sl']),'status':"open",'pnl':0,'lot':trade['lot'],'initial_lot':trade['lot'],
                            'optionentry':float(self.prices[trade['option']]),'optionexit':float(self.prices[trade['option']]),'optionlot':int(optionlot),
                            'optionname':str(option), 'pnlhalf':0,"decision":"intrade"}
                            if self.real:
                                z=self.broker_collection.find_one({'user':trade['user']})
                                if z['selectedbroker']=='shoonya':
                                    ret = self.shoonya[trade['user']].place_order(buy_or_sell='B', product_type='M',
                                        exchange=exch, tradingsymbol=trade['optionname'], 
                                        quantity=int(trade['optionlot'])*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                        retention='DAY', remarks='my_order_001')
                                elif z['selectedbroker']=='aliceblue':
                                    instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, pos['optionname'])
                                    ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Buy ,
                                                 instrument = instrument,
                                                 quantity = int(trade['optionlot'])*int(trade['lot']),
                                                 order_type = OrderType.Market,
                                                 product_type =ProductType.Delivery,
                                                 price = 0.0,
                                                 trigger_price = None,
                                                 stop_loss = None,
                                                 square_off = None,
                                                 trailing_sl = None,
                                                 is_amo = False,
                                                 order_tag='order1')
                            self.positions[int(trade['entry_id'])]=pos
                            self.positionsids.append(trade['entry_id'])
                            self.fakeorders[trade['entry_id']]['status']='closed'
                            trade['status']='closed'
                            trade['exittime']=pos['time']
                            j = WebOrder(trade)
                            self.positions_collection.insert_one(pos)
                            self.orders_collection.update_one({'entry_id': trade['entry_id']}, {'$set': j.__dict__})
                        elif trade['option_type']=='PE':
                            
                            exch='NFO'
                            if trade['symbol']=='CRUDEOIL':
                                exch='MCX'
                            option,optionlot=self.OptionSelect( trade['symbol'], trade['option_type'], trade['strike'])
                            trade['option']=option
                            self.add_symbol_to_websocket(option)
                            print(option)
                            if option not in list(self.prices.keys()):
                                

                                self.add_symbol_to_websocket(option)
                            pos={'user':str(trade['user']),'time':int(datetime.datetime.now().timestamp()),'entry_id':int(trade['entry_id']),'symbol':trade['symbol'],'entry_price':float(self.prices[trade['symbol']])
                            ,'side':trade['option_type'],'tp_1':float(self.prices[trade['symbol']]-trade['tp_1']),
                            'tp_2':float(self.prices[trade['symbol']]-trade['tp_2']),'trail':int(0),'comparator_type':trade['comparator_type'],'track':trade['trigger_type'], 'tsl':float(self.prices[trade['symbol']]+trade['trail_stoploss']),'sl':float(self.prices[trade['symbol']]+trade['sl']),'status':"open",'pnl':0,'lot':int(trade['lot']),'initial_lot':int(trade['lot']),
                            'optionentry':float(self.prices[trade['option']]),'optionexit':float(self.prices[trade['option']]),'optionlot':int(optionlot),
                            'optionname':str(option), 'pnlhalf':0,"decision":"intrade"}
                            if self.real:
                                z=self.broker_collection.find_one({'user':trade['user']})
                                if z['selectedbroker']=='shoonya':
                                    ret = self.shoonya[trade['user']].place_order(buy_or_sell='B', product_type='M',
                                        exchange=exch, tradingsymbol=trade['optionname'], 
                                        quantity=int(trade['optionlot'])*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                        retention='DAY', remarks='my_order_001')
                                elif z['selectedbroker']=='aliceblue':
                                    instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, pos['optionname'])
                                    ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Buy ,
                                                 instrument = instrument,
                                                 quantity = int(trade['optionlot'])*int(trade['lot']),
                                                 order_type = OrderType.Market,
                                                 product_type =ProductType.Delivery,
                                                 price = 0.0,
                                                 trigger_price = None,
                                                 stop_loss = None,
                                                 square_off = None,
                                                 trailing_sl = None,
                                                 is_amo = False,
                                                 order_tag='order1')
                            self.positions[int(trade['entry_id'])]=pos
                            self.positionsids.append(trade['entry_id'])
                            self.fakeorders[trade['entry_id']]['status']='closed'
                            trade['status']='closed'
                            trade['exittime']=pos['time']
                            j = WebOrder(trade)
                            self.positions_collection.insert_one(pos)
                            self.orders_collection.update_one({'entry_id': trade['entry_id']}, {'$set': j.__dict__})


    def sell(self,trade):
        #print('i ak positions')
        if trade['track']=='On Spot':
            exch='NFO'
            if trade['side']=='CE':
                trade['optionexit']=self.prices[trade['optionname']]
                trade['pnl']=int((self.prices[trade['optionname']]-trade['optionentry'])*trade['lot']*trade['optionlot'])
                if trade['initial_lot']!=trade['lot']:
                    trade['pnl']=int(trade['pnlhalf']+trade['pnl'])
                
                if self.prices[trade['symbol']]>=trade['tp_1'] and trade['initial_lot']==trade['lot']:
                    trade['lot']=trade['lot']/2
                    trade['pnlhalf']=trade['pnl']/2
                    if self.real:

                        z=self.broker_collection.find_one({'user':trade['user']})
                        if z['selectedbroker']=='shoonya':
                            ret = self.shoonya[trade['user']].place_order(buy_or_sell='S', product_type='M',
                                exchange=exch, tradingsymbol=trade['optionname'], 
                                quantity=int(trade['optionlot'])*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                retention='DAY', remarks='my_order_001')
                        elif z['selectedbroker']=='aliceblue':
                            instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['optionname'])
                            ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Sell ,
                                         instrument = instrument,
                                         quantity = int(trade['optionlot'])*int(trade['lot']),
                                         order_type = OrderType.Market,
                                         product_type =ProductType.Delivery,
                                         price = 0.0,
                                         trigger_price = None,
                                         stop_loss = None,
                                         square_off = None,
                                         trailing_sl = None,
                                         is_amo = False,
                                         order_tag='order1')
                    print(f'{str(datetime.datetime.now())} :: ### TP 1 HIT ### ')
                elif self.prices[trade['symbol']]>=trade['tp_2']:
                    if self.real:
                        
                        z=self.broker_collection.find_one({'user':trade['user']})
                        if z['selectedbroker']=='shoonya':
                            ret = self.shoonya[trade['user']].place_order(buy_or_sell='S', product_type='M',
                                exchange=exch, tradingsymbol=trade['optionname'], 
                                quantity=int(trade['optionlot'])*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                retention='DAY', remarks='my_order_001')
                        elif z['selectedbroker']=='aliceblue':
                            instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['optionname'])
                            ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Sell ,
                                         instrument = instrument,
                                         quantity = int(trade['optionlot'])*int(trade['lot']),
                                         order_type = OrderType.Market,
                                         product_type =ProductType.Delivery,
                                         price = 0.0,
                                         trigger_price = None,
                                         stop_loss = None,
                                         square_off = None,
                                         trailing_sl = None,
                                         is_amo = False,
                                         order_tag='order1')
                    #trade['lot']-1
                    print(f'{str(datetime.datetime.now())} :: ### TP 2 HIT ### ')
                    trade['lot']=0
                    trade['status']='close'
                    
                elif self.prices[trade['symbol']]<=trade['sl']:
                    print(f'{str(datetime.datetime.now())} :: ### SL HIT ### ')
                    trade['lot']=0
                    trade['status']='close'
                    if self.real:
                        
                        z=self.broker_collection.find_one({'user':trade['user']})
                        if z['selectedbroker']=='shoonya':
                            ret = self.shoonya[trade['user']].place_order(buy_or_sell='S', product_type='M',
                                exchange=exch, tradingsymbol=trade['optionname'], 
                                quantity=int(trade['optionlot'])*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                retention='DAY', remarks='my_order_001')
                        elif z['selectedbroker']=='aliceblue':
                            instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['optionname'])
                            ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Sell ,
                                         instrument = instrument,
                                         quantity = int(trade['optionlot'])*int(trade['lot']),
                                         order_type = OrderType.Market,
                                         product_type =ProductType.Delivery,
                                         price = 0.0,
                                         trigger_price = None,
                                         stop_loss = None,
                                         square_off = None,
                                         trailing_sl = None,
                                         is_amo = False,
                                         order_tag='order1')
                elif self.prices[trade['symbol']]<=trade['tsl']:
                    if self.real:
                        
                        z=self.broker_collection.find_one({'user':trade['user']})
                        if z['selectedbroker']=='shoonya':
                            ret = self.shoonya[trade['user']].place_order(buy_or_sell='S', product_type='M',
                                exchange=exch, tradingsymbol=trade['optionname'], 
                                quantity=int(trade['optionlot'])*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                retention='DAY', remarks='my_order_001')
                        elif z['selectedbroker']=='aliceblue':
                            instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['optionname'])
                            ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Sell ,
                                         instrument = instrument,
                                         quantity = int(trade['optionlot'])*int(trade['lot']),
                                         order_type = OrderType.Market,
                                         product_type =ProductType.Delivery,
                                         price = 0.0,
                                         trigger_price = None,
                                         stop_loss = None,
                                         square_off = None,
                                         trailing_sl = None,
                                         is_amo = False,
                                         order_tag='order1')
                    print(f'{str(datetime.datetime.now())} :: ### TSL HIT ### ')
                    trade['lot']=0
                    trade['status']='close'
                    
                elif trade['decision']=='exitit':
                    if self.real:
                        
                        z=self.broker_collection.find_one({'user':trade['user']})
                        if z['selectedbroker']=='shoonya':
                            ret = self.shoonya[trade['user']].place_order(buy_or_sell='S', product_type='M',
                                exchange=exch, tradingsymbol=trade['optionname'], 
                                quantity=int(trade['optionlot'])*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                retention='DAY', remarks='my_order_001')
                        elif z['selectedbroker']=='aliceblue':
                            instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['optionname'])
                            ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Sell ,
                                         instrument = instrument,
                                         quantity = int(trade['optionlot'])*int(trade['lot']),
                                         order_type = OrderType.Market,
                                         product_type =ProductType.Delivery,
                                         price = 0.0,
                                         trigger_price = None,
                                         stop_loss = None,
                                         square_off = None,
                                         trailing_sl = None,
                                         is_amo = False,
                                         order_tag='order1')
                    print(f'{str(datetime.datetime.now())} :: ### USER EXIT HIT ### ')
                    trade['lot']=0
                    trade['status']='close'
                    
                #print(trade)
            elif trade['side']=='PE':
                trade['optionexit']=self.prices[trade['optionname']]
                trade['pnl']=int((self.prices[trade['optionname']]-trade['optionentry'])*trade['lot']*trade['optionlot'])

                if trade['initial_lot']!=trade['lot']:
                    trade['pnl']=int(trade['pnlhalf']+trade['pnl'])

                if self.prices[trade['symbol']]<=trade['tp_1'] and trade['initial_lot']==trade['lot']:
                    trade['lot']=trade['lot']/2
                    trade['pnlhalf']=trade['pnl']/2
                    if self.real:
                        
                        z=self.broker_collection.find_one({'user':trade['user']})
                        if z['selectedbroker']=='shoonya':
                            ret = self.shoonya[trade['user']].place_order(buy_or_sell='S', product_type='M',
                                exchange=exch, tradingsymbol=trade['optionname'], 
                                quantity=int(trade['optionlot'])*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                retention='DAY', remarks='my_order_001')
                        elif z['selectedbroker']=='aliceblue':
                            instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['optionname'])
                            ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Sell ,
                                         instrument = instrument,
                                         quantity = int(trade['optionlot'])*int(trade['lot']),
                                         order_type = OrderType.Market,
                                         product_type =ProductType.Delivery,
                                         price = 0.0,
                                         trigger_price = None,
                                         stop_loss = None,
                                         square_off = None,
                                         trailing_sl = None,
                                         is_amo = False,
                                         order_tag='order1')
                    print(f'{str(datetime.datetime.now())} :: ### TP 1 HIT ### ')
                elif self.prices[trade['symbol']]<=trade['tp_2']:
                    #trade['lot']-1
                    if self.real:
                        
                        z=self.broker_collection.find_one({'user':trade['user']})
                        if z['selectedbroker']=='shoonya':
                            ret = self.shoonya[trade['user']].place_order(buy_or_sell='S', product_type='M',
                                exchange=exch, tradingsymbol=trade['optionname'], 
                                quantity=int(trade['optionlot'])*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                retention='DAY', remarks='my_order_001')
                        elif z['selectedbroker']=='aliceblue':
                            instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['optionname'])
                            ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Sell ,
                                         instrument = instrument,
                                         quantity = int(trade['optionlot'])*int(trade['lot']),
                                         order_type = OrderType.Market,
                                         product_type =ProductType.Delivery,
                                         price = 0.0,
                                         trigger_price = None,
                                         stop_loss = None,
                                         square_off = None,
                                         trailing_sl = None,
                                         is_amo = False,
                                         order_tag='order1')
                    print(f'{str(datetime.datetime.now())} :: ### TP 2 HIT ### ')
                    trade['lot']=0
                    trade['status']='close'
                elif self.prices[trade['symbol']]>=trade['sl']:
                    if self.real:
                        
                        z=self.broker_collection.find_one({'user':trade['user']})
                        if z['selectedbroker']=='shoonya':
                            ret = self.shoonya[trade['user']].place_order(buy_or_sell='S', product_type='M',
                                exchange=exch, tradingsymbol=trade['optionname'], 
                                quantity=int(trade['optionlot'])*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                retention='DAY', remarks='my_order_001')
                        elif z['selectedbroker']=='aliceblue':
                            instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['optionname'])
                            ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Sell ,
                                         instrument = instrument,
                                         quantity = int(trade['optionlot'])*int(trade['lot']),
                                         order_type = OrderType.Market,
                                         product_type =ProductType.Delivery,
                                         price = 0.0,
                                         trigger_price = None,
                                         stop_loss = None,
                                         square_off = None,
                                         trailing_sl = None,
                                         is_amo = False,
                                         order_tag='order1')
                    print(f'{str(datetime.datetime.now())} :: ### SL HIT ### ')
                    trade['lot']=0
                    trade['status']='close'
                    
                elif self.prices[trade['symbol']]>=trade['tsl']:
                    if self.real:
                        
                        z=self.broker_collection.find_one({'user':trade['user']})
                        if z['selectedbroker']=='shoonya':
                            ret = self.shoonya[trade['user']].place_order(buy_or_sell='S', product_type='M',
                                exchange=exch, tradingsymbol=trade['optionname'], 
                                quantity=int(trade['optionlot'])*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                retention='DAY', remarks='my_order_001')
                        elif z['selectedbroker']=='aliceblue':
                            instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['optionname'])
                            ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Sell ,
                                         instrument = instrument,
                                         quantity = int(trade['optionlot'])*int(trade['lot']),
                                         order_type = OrderType.Market,
                                         product_type =ProductType.Delivery,
                                         price = 0.0,
                                         trigger_price = None,
                                         stop_loss = None,
                                         square_off = None,
                                         trailing_sl = None,
                                         is_amo = False,
                                         order_tag='order1')
                    print(f'{str(datetime.datetime.now())} :: ### TSL HIT ### ')
                    trade['lot']=0
                    trade['status']='close'
                    
                elif trade['decision']=='exitit':
                    if self.real:
                        
                        z=self.broker_collection.find_one({'user':trade['user']})
                        if z['selectedbroker']=='shoonya':
                            ret = self.shoonya[trade['user']].place_order(buy_or_sell='S', product_type='M',
                                exchange=exch, tradingsymbol=trade['optionname'], 
                                quantity=int(trade['optionlot'])*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                retention='DAY', remarks='my_order_001')
                        elif z['selectedbroker']=='aliceblue':
                            instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['optionname'])
                            ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Sell ,
                                         instrument = instrument,
                                         quantity = int(trade['optionlot'])*int(trade['lot']),
                                         order_type = OrderType.Market,
                                         product_type =ProductType.Delivery,
                                         price = 0.0,
                                         trigger_price = None,
                                         stop_loss = None,
                                         square_off = None,
                                         trailing_sl = None,
                                         is_amo = False,
                                         order_tag='order1')
                    print(f'{str(datetime.datetime.now())} :: ### USER EXIT HIT ### ')
                    trade['lot']=0
                    trade['status']='close'
                    
            trade['exittime']=int(datetime.datetime.now().timestamp())
            self.positions[trade['entry_id']]=trade
            self.positions_collection.update_one({'entry_id': trade['entry_id']}, {'$set': trade })
            

    
    def _symboltransformmonthfut(self,date,symbol):
        if 'Current Month' in date:
            return symbol.upper()+'-I'
        elif 'Next Month' in date:
            return symbol.upper()+'-II'
        elif 'Third Month' in date:
            return symbol.upper()+'-III'

    

    def process_order_strategy(self,trade):
        #if trade['user'] in list(self.alice.keys()):
        #if (trade['status'] != 'closed' ):
            #print('hello')
        #print(trade['strategy'])
        if trade['strategy'] == 'EORDER':
            self.EORDER(trade)
        elif trade['strategy']=='FRACTALORDER':
            self.FRACTALORDER(trade)
        elif trade['strategy']=='FRACTALNUBIAORDER':
            #print(trade)
            self.FRACTALNUBIAORDER(trade)
        elif trade['strategy']=='FRACTALNUBIATIMEORDER':
            self.FRACTALNUBIATIMEORDER(trade)
        elif trade['strategy']=='FRACTALNUBIATIMEHEDGEORDER':
            
            self.FRACTALNUBIATIMEHEDGEORDER(trade)

        elif trade['strategy']=='FRACTALNUBIATIMEHEDGEOPTIONORDER':
            #print(trade['strategy'])
            self.FRACTALNUBIATIMEHEDGEOPTIONORDER(trade)
        elif trade['strategy']=='FRACTALHEDGEORDER':
            self.FRACTALHEDGEORDER(trade)
            
        
        elif trade['strategy']=='WMAORDER':
            self.WMAORDER(trade)
    def process_equity_strategy(self,trade):
        #if trade['user'] in list(self.alice.keys()):
        #if (trade['status'] != 'closed' ):
            #print('hello')
        if trade['strategy'] == 'SSEQUITY':
            self.CHARTINK(trade)
        #elif trade['strategy'] == 'SSEQUITYFNO':
        #    self.TOPBOTTOM(trade)
    def process_strategy(self,trade):
        #if trade['user'] in list(self.alice.keys()):
        #if (trade['status'] != 'closed' ):
            #print('hello')
        if trade['strategy'] == 'SSALGO':
            self.SSALGO(trade)
        elif trade['strategy'] == 'EMA':
            self.EMA(trade)
        elif trade['strategy'] == 'PEMA':
            self.PEMA(trade)
        elif trade['strategy'] == 'RF':
            self.RF(trade)
        elif trade['strategy'] == 'SSAUTO':
            self.UTBOT(trade)
        elif trade['strategy'] == 'SSTRIKE':
            self.SSTRIKE(trade)
    def _dataorderscript(self):
        
        #self.api.subscribe(self.subscribe_list)
        while True:
            try:
                #print('start')
                start=datetime.datetime.now()
                
                '''for symbol in self.fibos:
                    #print(self.fibos[symbol])
                    grouped=self.dataframes[symbol].groupby(pd.Grouper(key='date', freq='W'))
                    df = grouped.get_group(list(grouped.groups.keys())[-1])
                    df['Lastclose']=df['close'].shift(1)
                    #print(df)
                    df1=self.fibosD[symbol]
                    

                    fibo_levels = [
                        "B0.236", "S0.236", "B0.382", "S0.382", "B0.5", "S0.5",
                        "B0.618", "S0.618", "B0.786", "S0.786", "B0.888", "S0.888",
                        "B1.0", "S1.0", "B1.236", "S1.236", "B1.272", "S1.272", "B1.618", "S1.618"
                    ]
                    #print(df1)
                    # Iterate through the levels and append travel levels for each
                    if symbol not in list(self.travel.keys()):#len(self.travel[symbol])<2:
                        for i,r in df.iterrows():
                            #print(r)
                            for level in fibo_levels:
                                if "B" in level:  # Buy levels
                                    self.append_travel_level(symbol,r['high'] > df1[level] > r['Lastclose'], level)
                                    self.append_travel_level(symbol,r['close'] < df1[level] < r['Lastclose'], level)
                                elif "S" in level:  # Sell levels
                                    self.append_travel_level(symbol,r['low'] < df1[level] < r['Lastclose'], level)
                                    self.append_travel_level(symbol,r['close'] > df1[level] > r['Lastclose'], level)

                '''
                pos=list(self.opositions_collection.find({'status': 'open'}))
                poss=[]
                for i in pos:
                    poss.append(i['botcode'])
                #print(poss)
                mains = list(self.strategy_collection.find({'$or': [{'status': {'$in': ['opened', 'paused']}}, {'position': 'in'}]}))
                if len(poss)>0:
                    mains1 = list(self.strategy_collection.find({'botcode': {'$in': poss}}))
                    if len(mains1)>0:
                        #print(mains1)
                        #print('add')
                        mains.extend(mains1)
                #with concurrent.futures.ThreadPoolExecutor(max_workers=5) as executor:
                #    executor.map(self.process_order_strategy, mains)
                #print(mains)
                for i in mains:
                    #print(i)
                    self.process_order_strategy(i)
                #print(f'total length {len(mains)}')
                #time.sleep(0.1)
                if self.testmode:
                    #print(self.prices)
                    time.sleep(1)
                end=datetime.datetime.now()
                #print('end game')
                #print(end-start)
                #print(f'data : {str(datetime.datetime.now())}')
            except Exception as e:
                #"staprint(Exception)
                print(f"Error in _order datascript: {e}")
                time.sleep(1)
                pass
    



    def _dataequityscript(self):
        now=datetime.datetime.now()
        midnight = now.replace(hour=0, minute=1, second=0, microsecond=0)
        self.timestamp = int(midnight.timestamp())
        #self.api.subscribe(self.subscribe_list)
        while True:
            try:
                #print(self.prices)
                #time.sleep(1)
                mains = list(self.strategy_collection.find({'$or': [{'status': {'$in': ['opened', 'paused']}}, {'position': 'in'},{'strategy': {'$in': ['SSEQUITY', 'SSEQUITYFNO']}}]}))

                #with concurrent.futures.ThreadPoolExecutor(max_workers=5) as executor:
                #    executor.map(self.process_equity_strategy, mains)
                for i in mains:
                    print(i)
                    self.process_equity_strategy(i)
                time.sleep(1)
                #time.sleep(1)
                if self.testmode:
                    #print(self.prices)
                    time.sleep(1)
                #print(f'data : {str(datetime.datetime.now())}')
            except Exception as e:
                #"staprint(Exception)
                print(f"Error in _dataequityscript: {e}")
                time.sleep(1)
                pass

    def _datascript(self):
        
        #self.api.subscribe(self.subscribe_list)
        while True:
            try:
                #print('start')
                #print(datetime.datetime.now())
                mains = list(self.strategy_collection.find({'$or': [{'status': {'$in': ['opened', 'paused']}}, {'position': 'in'}]}))

                #with concurrent.futures.ThreadPoolExecutor(max_workers=5) as executor:
                #    executor.map(self.process_strategy, mains)
                for i in mains:
                    #print(i)
                    self.process_strategy(i)

                time.sleep(1)
                if self.testmode:
                    #print(self.prices)
                    time.sleep(1)
                #print(f'data : {str(datetime.datetime.now())}')
                #print(self.prices)
            except Exception as e:
                #"staprint(Exception)
                print(f"Error in _datascript: {e}")
                time.sleep(1)
                pass
    

    def CHARTINK(self,trade):
        #signal-1 for buy -1 for sell
        if self.testmode or ((trade['user'] in self.userloggedin) and (datetime.date.today().weekday() < self.marketdays)):
            try:
                exSignal=0
                Signal=0
                #print(trade)
                allpositions=list(self.opositions_collection.find({'user':trade['user'], 'exittime': {'$gte': self.timestamp}}))
                positions=list(self.opositions_collection.find({'user':trade['user'],'status':"open",'botcode':trade['botcode']}))
                dfpositions=pd.DataFrame(positions)
                dfallpositions=pd.DataFrame(allpositions)
                if not trade['user'] in list( self.userstockcount.keys() ):
                    self.userstockcount[trade['user']]=len(positions)

                stocklist=['RBLBANK','TCS','INFY','IDBI','JIOFIN']
                Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime("15:29", '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                if trade['status']=='opened':
                    if len(dfpositions) <= int(trade['stocks']):
                        if Intraday or positional or self.testmode:
                            for s in self.newsignalstocklist:
                                if "ETF" not in s:
                                    if (dfallpositions.empty) or s not in list(dfallpositions['symbol']):
                                        if not dfpositions.empty:
                                            if s not in list(dfpositions['symbol']):
                                                self.EBUY(trade,s)
                                        else:
                                            self.EBUY(trade,s)

                self.EBUYEXIT(trade)


            except Exception as e:
                print(f"Error in CHARTINK: {e}")
    def SSTRIKE(self,trade):
        #signal-1 for buy -1 for sell
        #print('striker')
        if self.testmode or ((trade['user'] in self.userloggedin) and (datetime.date.today().weekday() < self.marketdays)):
            try:
                if 'timetowait' not in list(trade.keys()):
                    trade['timetowait']=int(datetime.datetime.now().timestamp())

                symbol=trade['symbol']
                Signal=0
                exSignal=0
                if 'onspot' in list(trade.keys()):
                    symbol=self._symboltransformmonthfut(trade['Expiry'],symbol)
                if trade['status']=='opened':
                    if  len(self.dataframes[symbol]) >0:#.empty:
                        tf='1m'
                        #if self.strategyinputs[trade['strategy']]['update']:
                        #    tf=self.strategyinputs[trade['strategy']]['timeframe']
                        #else:
                        tf=trade['timeframe']
                        df=self.dataframes[symbol].iloc[-self.candleswitch[tf]:]
                        df['date']=pd.to_datetime(df['time'],format='%d-%m-%Y %H:%M:%S')#+pd.to_timedelta(1,'minutes')
                        df['dates']=df['date'].dt.date
                        df['weekday']=df['date'].dt.weekday
                        df=df[df['weekday']<5]
                        df.set_index('date', inplace = True)
                        if trade['symbol']=='CRUDEOIL':
                            df=df.between_time('8:59', '23:55')
                        else:
                            df=df.between_time('9:14', '15:30')

                        gp = df.groupby('dates')
                        dfList = []
                        
                        for k, res in gp:
                            resampledf = res.resample('{}T'.format(self.timeswitch[tf]), origin='start').agg({'open': 'first', 
                                                           'high': 'max', 
                                                         'low': 'min', 
                                                         'close': 'last','volume':'sum'})
                            resampledf.reset_index(inplace=True)
                            #print(resampledf)
                            dfList.append(resampledf)
                        #print(dfList)

                        df1 = pd.concat(dfList,ignore_index = True)
                        #print(dfList)
                        df=df.reset_index()
                        lasttimedate=df1['date'].iloc[-1]+pd.to_timedelta(int(self.timeswitch[tf])-1,'minutes')
                        #print(lasttimedate)
                        if lasttimedate==df['date'].iloc[-1]:
                            df1=df1
                        else:
                            df1=df1.iloc[:-1]
                            #print('candle not as_completed')
                        #print(df1.tail(10))
                        #df1=df1[df1['date'].dt.weekday<5]
                        Signal=0

                        #if self.strategyinputs[trade['strategy']]['update']:
                        #    ema1=TA.EMA(df1,int(self.strategyinputs[trade['strategy']]['r1']))
                        #    ema2=TA.EMA(df1,int(self.strategyinputs[trade['strategy']]['k1']))
                        #else:  
                         
                        
                        ema1= df1['high'].ewm(span=int(trade['r1']), adjust=False).mean()
                        #ema2=TA.EMA(df1['low'],int(trade['k1']))
                        ema2= df1['low'].ewm(span=int(trade['r1']), adjust=False).mean()
                        
                        df1['short']=ema1
                        df1['long']=ema2
                        
                        #df1['result']=np.where(df1['short']>df1['long'],0,np.where(df1['short']<df1['long'],1,2))
                        df1['result']=np.where((df1['close']>df1['long']) & (df1['close'].shift(1)>df1['long']) & (df1['close']>df1['short']),0,np.where((df1['long']>df1['close']) & (df1['long']>df1['close'].shift(1)),1,2))
                        df1=df1[df1['result']!=2]
                        trends=list(df1['result'])
                        trends1=list(df1['result'])
                        #print(df1[df1['result']!=df1['result'].shift(1)].tail(5)) 
                        #print(df1)
                        #print(trade['timeframe'])
                        #print(trends)
                        #print(trends1)
                        exSignal=0
                        #if True :#datetime.datetime.now().time()>datetime.datetime.strptime(config['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(config['ExitTime'], '%H:%M').time()
                        if trade['Newsignal'] :
                            if trends[-trade['candle1']] !=trends[-trade['candle2']]  and  trends1[-trade['candle1']] !=trends1[-trade['candle2']]:
                                if (trends[-trade['candle1']]==0) and (trends1[-trade['candle1']]==0):
                                    Signal=1
                                elif (trends[-trade['candle1']]==1) and (trends1[-trade['candle1']]==1):
                                    Signal=-1

                            if (trends[-trade['candle1']]==0):
                                exSignal=1
                            elif (trends[-trade['candle1']]==1):
                                exSignal=-1
                        elif not trade['Newsignal'] :
                            if  (trends[-trade['candle1']] ==trends[-trade['candle2']] and trends1[-trade['candle1']] ==trends1[-trade['candle2']]) or (trends[-trade['candle1']] !=trends[-trade['candle2']]  and  trends1[-trade['candle1']] !=trends1[-trade['candle2']]):
                                if (trends[-trade['candle1']]==0) and (trends1[-trade['candle1']]==0):
                                    Signal=1
                                elif (trends[-trade['candle1']]==1) and (trends1[-trade['candle1']]==1):
                                    Signal=-1
                            if (trends[-trade['candle1']]==0):
                                exSignal=1
                            elif (trends[-trade['candle1']]==1):
                                exSignal=-1
                        else:
                            Signal=0
                            exSignal=0
                trade['decision']='intrade'
                if self.controls[trade['symbol']]['controlmode']:
                    if self.controls[trade['symbol']]['Buytrade'] and (not self.controls[trade['symbol']]['Selltrade']):
                        trade['decision']='intrade'
                        Signal=1
                        exSignal=1
                    elif self.controls[trade['symbol']]['Selltrade'] and (not self.controls[trade['symbol']]['Buytrade']):
                        trade['decision']='intrade'
                        Signal=-1
                        exSignal=-1
                    else:
                        trade['decision']='exitit'
                        Signal=0
                        exSignal=0
                
                if 'onspot' in list(trade.keys()):
                    #print('.nothinds')
                    Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime("15:29", '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                    positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                    if Intraday or positional or self.testmode:
                        if trade['position']=='in':
                            #print('Hello')
                            self.FEXIT(trade,Signal)

                    if  trade['position']=='out' and trade['status']=='opened' and trade['timetowait'] <= int(datetime.datetime.now().timestamp()):
                        Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                        positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                        if Intraday or positional or self.testmode:
                            if Signal==1:
                                print(trade)
                                self.FBUY(trade,"BUY",Signal)
                            elif Signal==-1:
                                print(trade)
                                self.FSELL(trade,"SELL",Signal)

                else:
                    Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime("15:29", '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                    positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                    if Intraday or positional or self.testmode :
                        if trade['position']=='in':
                            #print(trade)
                            if trade['BSmode']:
                                self.OBUYEXIT(trade,Signal,exSignal)
                                #self.strategy_collection.update_one({'botname': trade['botname']}, {'$set': {'position':'out'} })
                            else:
                                self.OSELLEXIT(trade,Signal,exSignal)
                    
                    if  trade['position']=='out' and trade['status']=='opened' and trade['timetowait'] <= int(datetime.datetime.now().timestamp()):
                        #print(trade)
                        Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                        positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                        if Intraday or positional or self.testmode:
                            if trade['BSmode']:
                                if Signal==1:
                                    print(trade)
                                    self.OBUY(trade,"CE",Signal)
                                    
                                elif Signal==-1:
                                    print(trade)
                                    self.OBUY(trade,"PE",Signal)
                                    #self.strategy_collection.update_one({'botname': trade['botname']}, {'$set': {'position':'in'} })
                            else:
                                if Signal==1:
                                    print(trade)
                                    self.OSELL(trade,"PE",Signal)
                                    #self.strategy_collection.update_one({'botname': trade['botname']}, {'$set': {'position':'in'} })
                                elif Signal==-1:
                                    print(trade)
                                    self.OSELL(trade,"CE",Signal)
                                    #self.strategy_collection.update_one({'botname': trade['botname']}, {'$set': {'position':'in'} })
                    
            
            except Exception as e:
                print(f"Error in SSTRIKE: {e}")
    def TOPBOTTOM(self,trade):

        if self.testmode or ((trade['user'] in self.userloggedin) and (datetime.date.today().weekday() < self.marketdays)):
            try:
                #print('hell')
                #deltasym={}
                if 'signalend' not in list(trade.keys()):
                    trade['signalend']='10:30'
                    del trade['_id']
                    self.strategy_collection.update_one({'botcode': trade['botcode']}, {'$set': trade })

                if (  datetime.datetime.now().time()>datetime.datetime.strptime('9:26', '%H:%M').time())  :
                    exSignal=0
                    Signal=0
                    tf='10m'
                    df=self.dataframes['NIFTY'].iloc[-self.candleswitch[tf]:]
                    df['date']=pd.to_datetime(df['time'],format='%d-%m-%Y %H:%M:%S')#+pd.to_timedelta(1,'minutes')
                    df['dates']=df['date'].dt.date
                    dates=(df['dates'].unique())
                    df.set_index('date', inplace = True)
                    df=df.between_time('9:14', '15:30')

                    gp = df.groupby('dates')
                    dfList = []
                    for k, res in gp:
                        resampledf = res.resample('{}T'.format(self.timeswitch[tf]), origin='start').agg({'open': 'first', 
                                                       'high': 'max', 
                                                     'low': 'min', 
                                                     'close': 'last','volume':'sum'})
                        resampledf.reset_index(inplace=True)
                        #print(resampledf)
                        dfList.append(resampledf)
                    #print(dfList)
                    #print('hello1')
                    df1 = pd.concat(dfList,ignore_index = True)
                    #print(dfList)
                    df=df.reset_index()
                    #print('hello2')
                    lasttimedate=df1['date'].iloc[-1]+pd.to_timedelta(int(self.timeswitch[tf])-1,'minutes')
                    #print(lasttimedate)
                    if lasttimedate==df['date'].iloc[-1]:
                        df1=df1
                    else:
                        df1=df1.iloc[:-1]

                    lvl1df1=df1[df1['date'].dt.date==dates[-1]]
                    lvl2df1=df1[df1['date'].dt.date==dates[-2]]
                    is_green=False
                    is_red=False

                    if lvl1df1['close'].iloc[-1] > lvl2df1['close'].iloc[-1]:
                        is_green=True#lvl1df1['close'].iloc[-1] > lvl2df1['close'].iloc[-1]
                        is_red=True#lvl1df1['close'].iloc[-1] < lvl2df1['close'].iloc[-1]
                    else:
                        is_green=False#lvl1df1['close'].iloc[-1] > lvl2df1['close'].iloc[-1]
                        is_red=True#lvl1df1['close'].iloc[-1] < lvl2df1['close'].iloc[-1]
                    if (self.strategyinputs[trade['strategy']]['update']) and (self.strategyinputs[trade['strategy']]['k2']==float(1)):
                        is_green=True
                        is_red=True

                    allpositions=list(self.opositions_collection.find({'user':trade['user'],'botcode':trade['botcode'], 'exittime': {'$gte': self.timestamp}}))
                    positions=list(self.opositions_collection.find({'user':trade['user'],'status':"open",'botcode':trade['botcode']}))
                    dfpositions=pd.DataFrame(positions)
                    dfallpositions=pd.DataFrame(allpositions)
                    Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime("15:29", '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                    positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                    if trade['status']=='opened':                
                        if Intraday or positional or self.testmode:
                            for s in self.topbottomsymbol:
                                #print('day0')
                                if s not in list(self.dataframes.keys()):
                                    self.dataframes[s]=[]
                                if s not in list(self.deltasym.keys()):
                                    self.deltasym[s]=False
                                lent=15
                                if '3m' in trade['timeframe']:
                                    lent=9
                                if len(self.dataframes[s]) >lent:#.empty:
                                    tf=trade['timeframe']
                                    if self.strategyinputs[trade['strategy']]['update']:
                                        tf=self.strategyinputs[trade['strategy']]['timeframe']
                                    else:
                                        tf=trade['timeframe']

                                    
                                    df=self.dataframes[s].iloc[-self.candleswitch[tf]:]
                                    #print('day2')
                                    #print(self.strategyinputs[trade['strategy']])
                                    df['date']=pd.to_datetime(df['time'],format='%d-%m-%Y %H:%M:%S')
                                    df['dates']=df['date'].dt.date
                                    df.set_index('date', inplace = True)
                                    gp = df.groupby('dates')
                                    dfList = []
                                    for k, res in gp:
                                        resampledf = res.resample('{}T'.format(self.timeswitch[tf]), origin='start').agg({'open': 'first', 
                                                                       'high': 'max', 
                                                                     'low': 'min', 
                                                                     'close': 'last','volume':'sum'})
                                        resampledf.reset_index(inplace=True)
                                        dfList.append(resampledf)
                                    df1 = pd.concat(dfList,ignore_index = True)
                                    df1['dates']=df1['date'].dt.date
                                    df=df.reset_index()
                                    lasttimedate=df1['date'].iloc[-1]+pd.to_timedelta(int(self.timeswitch[tf])-1,'minutes')
                                    #print(lasttimedate)
                                    if lasttimedate==df['date'].iloc[-1]:
                                        df1=df1
                                    else:
                                        df1=df1.iloc[:-1]

                                    #print('day3')
                                    df1['sma']=TA.SMA(df1,int(8))
                                    df1=df1[df1['dates']==df1['dates'].iloc[-1]]
                                    #df=df1
                                    self.topbottomsymbol=list(set(self.topbottomsymbol))
                                    #print(self.topbottomsymbol)
                                    df2=df1.iloc[2:]
                                    df1=df1.iloc[:2]
                                    #print(df1)
                                    high=max(df1['high'])
                                    low=min(df1['low'])
                                    #is_breakout=high<max(df2['close'])
                                    if s in self.topbottombuylist:
                                        if s not in list(self.breakoutexit.keys()):
                                            self.breakoutexit[s]=False
                                    if s in self.topbottomselllist:
                                        if s not in list(self.breakoutexitsell.keys()):
                                            self.breakoutexitsell[s]=False
                                    #print(self.breakoutexit)

                                    #print()
                                    #print('hello1')
                                    is_breakout=False
                                    is_breakoutsell=False
                                    if s in self.topbottombuylist:
                                        if len(df2)>1:
                                            is_breakout=high<float(df2['close'].iloc[-1])# and high>df2['close'].iloc[-2]
                                        else:
                                            is_breakout=high<float(df2['close'].iloc[-1])
                                        self.deltasym[s]=is_breakout
                                    #print('hello2')
                                    if s in self.topbottomselllist:
                                        if len(df2)>1:
                                            is_breakoutsell=low>float(df2['close'].iloc[-1])# and high>df2['close'].iloc[-2]
                                        else:
                                            is_breakoutsell=low>float(df2['close'].iloc[-1])
                                        self.deltasym[s]=is_breakoutsell
                                    #print('hello3')
                                    #print(self.topbottombuylist)
                                    if len(df2)>2:
                                        if s in self.topbottombuylist:
                                            self.breakoutexit[s]=float(df2['sma'].iloc[-2]) > float(df2['close'].iloc[-2]) and float(df2['sma'].iloc[-1]) > float(df2['close'].iloc[-1])# and  df2['sma'].iloc[-2] > df2['sma'].iloc[-1] # and df2['sma'].iloc[-3] < df2['close'].iloc[-3] #and df2['close'].iloc[-2] < df2['open'].iloc[-2] and df2['close'].iloc[-1] < df2['open'].iloc[-1]
                                        if s in self.topbottomselllist:
                                            self.breakoutexitsell[s]=float(df2['sma'].iloc[-2] )< float(df2['close'].iloc[-2]) and float(df2['sma'].iloc[-1]) < float(df2['close'].iloc[-1]) #and  df2['sma'].iloc[-2] < df2['sma'].iloc[-1]# and df2['sma'].iloc[-3] < df2['close'].iloc[-3] #and df2['close'].iloc[-2] < df2['open'].iloc[-2] and df2['close'].iloc[-1] < df2['open'].iloc[-1]
                                    buy=(is_breakout and (is_green) and (float(df2['close'].iloc[-1]) >float(df2['sma'].iloc[-1])) and (s in self.topbottombuylist))
                                    sell= (is_breakoutsell and ( is_red) and (float(df2['close'].iloc[-1]) <float(df2['sma'].iloc[-1])) and  (s in self.topbottomselllist))
                                    #print(s,buy,sell)
                                    
                                    positions=list(self.opositions_collection.find({'user':trade['user'],'status':"open",'botcode':trade['botcode']}))
                                    spositions=len(list(self.opositions_collection.find({'user':trade['user'],'botcode':trade['botcode'],'symbol':s, 'exittime': {'$gte': self.timestamp}}))) ==0
                                    if len(positions) < (int(trade['stocks'])):
                                        if datetime.datetime.strptime('9:20', '%H:%M').time()< datetime.datetime.now().time()<datetime.datetime.strptime(trade['signalend'], '%H:%M').time():

                                            if spositions and (buy or sell):
                                                #print('bhai')
                                                if trade['positiontype']=='Equity':
                                                    self.EBUY(trade,s)#.replace('-EQ',''))
                                                if trade['positiontype']=='Options':
                                                    self.EOBUY(trade,s)#.replace('-EQ',''))
                                                if trade['positiontype']=='Future':
                                                    #print('i am tje world')
                                                    self.EFBUY(trade,s)
                #print(self.deltasym)
                self.EBUYEXIT(trade)


            except Exception as e:
                #time.sleep(1)
                print(f"Error in TOPBOTTOM: {e}")

                
                
    def EMA(self,trade):
        #signal-1 for buy -1 for sell
        if self.testmode or ((trade['user'] in self.userloggedin) and (datetime.date.today().weekday() < self.marketdays)):
            try:
                if 'timetowait' not in list(trade.keys()):
                    trade['timetowait']=int(datetime.datetime.now().timestamp())
                exSignal=0
                Signal=0

                symbol=trade['symbol']
                #print(symbol)
                if 'onspot' in list(trade.keys()):
                    symbol=self._symboltransformmonthfut(trade['Expiry'],symbol)

                #print(symbol)
                #print(trade)
                if trade['status']=='opened':
                    if  len(self.dataframes[symbol]) >0:#.empty:
                        tf='1m'
                        #print(self.strategyinputs[trade['strategy']]['update'])
                        #print()
                        if self.strategyinputs[trade['strategy']]['update']:
                            tf=self.strategyinputs[trade['strategy']]['timeframe']
                        else:
                            tf=trade['timeframe']
                        df=self.dataframes[symbol].iloc[-self.candleswitch[tf]:]


                        df['date']=pd.to_datetime(df['time'],format='%d-%m-%Y %H:%M:%S')#+pd.to_timedelta(1,'minutes')
                        #print(df)
                        df['dates']=df['date'].dt.date
                        df.set_index('date', inplace = True)
                        if trade['symbol']=='CRUDEOIL':
                            df=df.between_time('8:59', '23:55')
                        else:
                            df=df.between_time('9:14', '15:30')

                        gp = df.groupby('dates')
                        dfList = []
                        for k, res in gp:
                            resampledf = res.resample('{}T'.format(self.timeswitch[tf]), origin='start').agg({'open': 'first', 
                                                           'high': 'max', 
                                                         'low': 'min', 
                                                         'close': 'last','volume':'sum'})
                            resampledf.reset_index(inplace=True)
                            #print(resampledf)
                            dfList.append(resampledf)
                        #print(dfList)

                        df1 = pd.concat(dfList,ignore_index = True)
                        #print(dfList)
                        df=df.reset_index()
                        lasttimedate=df1['date'].iloc[-1]+pd.to_timedelta(int(self.timeswitch[tf])-1,'minutes')
                        #print(lasttimedate)
                        if lasttimedate==df['date'].iloc[-1]:
                            df1=df1
                        else:
                            df1=df1.iloc[:-1]
                            #print('candle not as_completed')
                        #print(df1.tail(10))
                        #print(df1)
                        Signal=0
                        if self.strategyinputs[trade['strategy']]['update']:
                            ema1=TA.EMA(df1,int(self.strategyinputs[trade['strategy']]['r1']))
                            ema2=TA.EMA(df1,int(self.strategyinputs[trade['strategy']]['k1']))
                        else:    
                            ema1=TA.EMA(df1,int(trade['r1']))
                            ema2=TA.EMA(df1,int(trade['k1']))
                        df1['short']=ema1
                        df1['long']=ema2
                        df1['result']=np.where(df1['short']>df1['long'],0,np.where(df1['short']<df1['long'],1,2))
                        trends=list(df1['result'])#self.ASSALGO(df1,trade['r1'],trade['k1'])
                        trends1=list(df1['result'])#self.ASSALGO(df1,trade['r2'],trade['k2'])
                        #print(df1)
                        #print(trade['timeframe'])
                        #print(trends[-5:])
                        #print(trends1)
                        
                        #if True :#datetime.datetime.now().time()>datetime.datetime.strptime(config['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(config['ExitTime'], '%H:%M').time()
                        if trade['Newsignal'] :
                            if trends[-trade['candle1']] !=trends[-trade['candle2']]  and  trends1[-trade['candle1']] !=trends1[-trade['candle2']]:
                                if (trends[-trade['candle1']]==0) and (trends1[-trade['candle1']]==0):
                                    Signal=1
                                elif (trends[-trade['candle1']]==1) and (trends1[-trade['candle1']]==1):
                                    Signal=-1

                            if (trends[-trade['candle1']]==0):
                                exSignal=1
                            elif (trends[-trade['candle1']]==1):
                                exSignal=-1
                        elif not trade['Newsignal']:
                            if  (trends[-trade['candle1']] ==trends[-trade['candle2']] and trends1[-trade['candle1']] ==trends1[-trade['candle2']]) or (trends[-trade['candle1']] !=trends[-trade['candle2']]  and  trends1[-trade['candle1']] !=trends1[-trade['candle2']]):
                                if (trends[-trade['candle1']]==0) and (trends1[-trade['candle1']]==0):
                                    Signal=1
                                elif (trends[-trade['candle1']]==1) and (trends1[-trade['candle1']]==1):
                                    Signal=-1
                            if (trends[-trade['candle1']]==0):
                                exSignal=1
                            elif (trends[-trade['candle1']]==1):
                                exSignal=-1
                        else:
                            Signal=0
                            exSignal=0
                trade['decision']='intrade'
                if self.controls[trade['symbol']]['controlmode']:
                    if self.controls[trade['symbol']]['Buytrade'] and (not self.controls[trade['symbol']]['Selltrade']):
                        trade['decision']='intrade'
                        Signal=1
                        exSignal=1
                    elif self.controls[trade['symbol']]['Selltrade'] and (not self.controls[trade['symbol']]['Buytrade']):
                        trade['decision']='intrade'
                        Signal=-1
                        exSignal=-1
                    else:
                        trade['decision']='exitit'
                        Signal=0
                        exSignal=0
                
                if 'onspot' in list(trade.keys()):
                    #print('.nothinds')
                    Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime("15:29", '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                    positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                    if Intraday or positional or self.testmode:
                        if trade['position']=='in':
                            #print('Hello')
                            self.FEXIT(trade,Signal)

                    if  trade['position']=='out' and trade['status']=='opened' and trade['timetowait'] <= int(datetime.datetime.now().timestamp()):
                        Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                        positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                        if Intraday or positional or self.testmode:
                            if Signal==1:
                                print(trade)
                                self.FBUY(trade,"BUY",Signal)
                            elif Signal==-1:
                                print(trade)
                                self.FSELL(trade,"SELL",Signal)

                else:
                    Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime("15:29", '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                    positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                    if Intraday or positional or self.testmode:
                        if trade['position']=='in':
                            #print(trade)
                            if trade['BSmode']:
                                self.OBUYEXIT(trade,Signal,exSignal)
                                #self.strategy_collection.update_one({'botname': trade['botname']}, {'$set': {'position':'out'} })
                            else:
                                self.OSELLEXIT(trade,Signal,exSignal)
                        
                    if  trade['position']=='out' and trade['status']=='opened' and trade['timetowait'] <= int(datetime.datetime.now().timestamp()):
                        #print(trade)
                        Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                        positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                        if Intraday or positional or self.testmode:
                            if trade['BSmode']:
                                if Signal==1:
                                    print(trade)
                                    self.OBUY(trade,"CE",Signal)
                                    
                                elif Signal==-1:
                                    print(trade)
                                    self.OBUY(trade,"PE",Signal)
                                    #self.strategy_collection.update_one({'botname': trade['botname']}, {'$set': {'position':'in'} })
                            else:
                                if Signal==1:
                                    print(trade)
                                    self.OSELL(trade,"PE",Signal)
                                    #self.strategy_collection.update_one({'botname': trade['botname']}, {'$set': {'position':'in'} })
                                elif Signal==-1:
                                    print(trade)
                                    self.OSELL(trade,"CE",Signal)
                                    #self.strategy_collection.update_one({'botname': trade['botname']}, {'$set': {'position':'in'} })
                    
            
            except Exception as e:
                print(f"Error in EMA: {e}")                
    def EORDER(self,trade):
        #signal-1 for buy -1 for sell
        if self.testmode or ((trade['user'] in self.userloggedin) and (datetime.date.today().weekday() < self.marketdays)):
            try:
                if trade:
                    symbol=trade['symbol']

                    trades=list(self.opositions_collection.find({'botcode':trade['botcode'],'status':'open','user':trade['user']}))
                    if len(trades)>0:
                        if trade['position']=='out':
                            trade['position']='in'
                        #trade['position']='in'
                    #if len(trades)==0:
                    trade['decision']='intrade'
                    if 'Expiry1' not in trade:
                        trade['Expiry1']=trade['Expiry']
                    if trade['option_type']=='FUT':
                        trade['Expiry']=trade['Expiry1']
                    if trade['status']=='opened':
                        
                        if  trade['position']=='out' and trade['status']=='opened':
                            
                                #self.strategy_collection.update_one({'botcode': trade['botcode'],'user':trade['user']}, {'$set': {'position':'out'} })
                                Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                                positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                                if Intraday or positional or self.testmode:


                                    if trade['BSmode']:
                                        if trade['comparator_type'] == '>=' and trade['direction_type']=='Up Side':
                                            Signal=1
                                            #print('cond1')
                                            if trade['option_type']=='CE' and trade['trigger_price']> self.prices[symbol]:
                                                self.OBUY(trade,"CE",Signal)
                                                
                                            elif trade['option_type']=='PE' and trade['trigger_price']> self.prices[symbol]:
                                                self.OBUY(trade,"PE",Signal)

                                            elif trade['option_type']=='FUT'  and trade['trigger_price']> self.prices[symbol]:
                                                print('con1')
                                                self.FBUY(trade,"BUY",Signal)
                                
                                        if trade['comparator_type'] == '>=' and trade['direction_type']=='Dn Side':
                                            Signal=1
                                            if trade['option_type']=='CE'  and trade['trigger_price']< self.prices[symbol]:
                                                self.OBUY(trade,"CE",Signal)
                                                
                                            elif trade['option_type']=='PE' and  trade['trigger_price']< self.prices[symbol]:
                                                Signal=1

                                                self.OBUY(trade,"PE",Signal)
                                            elif trade['option_type']=='FUT' and  trade['trigger_price']< self.prices[symbol]:
                                                Signal=1
                                                #self.FBUY(trade,"BUY",Signal)
                                                self.FSELL(trade,"SELL",Signal)

                                        if trade['comparator_type'] == '<=' and trade['direction_type']=='Up Side':
                                            if trade['option_type']=='CE' and  trade['trigger_price'] > self.prices[symbol]:
                                                #print(trade)
                                                Signal=1
                                                self.OBUY(trade,"CE",Signal)
                                            elif trade['option_type']=='PE' and  trade['trigger_price'] > self.prices[symbol]:
                                                #print(trade)
                                                Signal=1
                                                self.OBUY(trade,"PE",Signal)
                                            elif trade['option_type']=='FUT' and  trade['trigger_price'] > self.prices[symbol]:
                                                #print(trade)
                                                Signal=1
                                                self.FBUY(trade,"BUY",Signal)

                                        if trade['comparator_type'] == '<=' and trade['direction_type']=='Dn Side':

                                            #print('cond4')
                                            if trade['option_type']=='CE' and  trade['trigger_price']> self.prices[symbol]:
                                                #print(trade)
                                                Signal=1
                                                self.OBUY(trade,"CE",Signal)
                                                
                                            elif trade['option_type']=='PE' and  trade['trigger_price']> self.prices[symbol]:
                                                #print(trade)
                                                Signal=1
                                                self.OBUY(trade,"PE",Signal)

                                            elif trade['option_type']=='FUT' and  trade['trigger_price']> self.prices[symbol]:
                                                Signal=1
                                                #self.FBUY(trade,"BUY",Signal)
                                                self.FSELL(trade,"SELL",Signal)
                                    else:
                                        if trade['comparator_type'] == '>=' and trade['direction_type']=='Up Side':

                                            #print('cond5')
                                            if trade['option_type']=='CE' and  trade['trigger_price']< self.prices[symbol]:
                                                #print(trade)
                                                Signal=-1
                                                self.OSELL(trade,"CE",Signal)
                                                
                                            elif trade['option_type']=='PE' and  trade['trigger_price']< self.prices[symbol]:
                                                #print(trade)
                                                Signal=-1
                                                self.OSELL(trade,"PE",Signal)
                                            elif trade['option_type']=='FUT' and  trade['trigger_price']< self.prices[symbol]:
                                                Signal=1
                                                #self.FBUY(trade,"BUY",Signal)
                                                self.FBUY(trade,"BUY",Signal)


                                        if trade['comparator_type'] == '>=' and trade['direction_type']=='Dn Side':

                                            #print('cond6')
                                            if trade['option_type']=='CE' and  trade['trigger_price']< self.prices[symbol]:
                                                #print(trade)
                                                Signal=1
                                                self.OSELL(trade,"CE",Signal)
                                                
                                            elif trade['option_type']=='PE' and  trade['trigger_price']< self.prices[symbol]:
                                                #print(trade)
                                                Signal=1
                                                self.OSELL(trade,"PE",Signal)
                                            elif trade['option_type']=='FUT' and  trade['trigger_price']< self.prices[symbol]:
                                                Signal=1
                                                #self.FBUY(trade,"BUY",Signal)
                                                self.FSELL(trade,"SELL",Signal)

                                        if trade['comparator_type'] == '<=' and trade['direction_type']=='Up Side':

                                            #print('cond7')
                                            if trade['option_type']=='CE' and  trade['trigger_price']> self.prices[symbol]:
                                                #print(trade)
                                                Signal=-1
                                                self.OSELL(trade,"CE",Signal)
                                                
                                            elif trade['option_type']=='PE'  and  trade['trigger_price']> self.prices[symbol]:
                                                #print(trade)
                                                Signal=-1
                                                self.OSELL(trade,"PE",Signal)
                                            elif trade['option_type']=='FUT' and  trade['trigger_price']> self.prices[symbol]:
                                                Signal=1
                                                #self.FBUY(trade,"BUY",Signal)
                                                self.FBUY(trade,"BUY",Signal)

                                        if trade['comparator_type'] == '<=' and trade['direction_type']=='Dn Side':

                                            #print('cond8')
                                            if trade['option_type']=='CE'  and  trade['trigger_price']> self.prices[symbol]:
                                                #print(trade)
                                                Signal=1
                                                self.OSELL(trade,"CE",Signal)
                                                
                                            elif trade['option_type']=='PE' and  trade['trigger_price']> self.prices[symbol]:
                                                #print(trade)
                                                Signal=1
                                                self.OSELL(trade,"PE",Signal)
                                            elif trade['option_type']=='FUT' and  trade['trigger_price']> self.prices[symbol]:
                                                Signal=1
                                                #self.FBUY(trade,"BUY",Signal)
                                                self.FSELL(trade,"SELL",Signal)
                        
                                #self.strategy_collection.update_one({'botname': trade['botname']}, {'$set': {'position':'out'} })

                    if trade['position']=='in':
                        #print(trade)
                        if trade['BSmode']:
                            if 'FUT' == trade['option_type']:
                                self.FOEEXIT(trade)
                            else:
                                self.OEBUYEXIT(trade)

                    
            except Exception as e:
                print(f"Error in EORDER: {e} {trade}")    

    


    def FRACTALORDER(self,trade):
        #signal-1 for buy -1 for sell
        if self.testmode or ((trade['user'] in self.userloggedin) and (datetime.date.today().weekday() < self.marketdays)):
            try:
                if trade:
                    symbol=trade['symbol']

                    trades=list(self.opositions_collection.find({'botcode':trade['botcode'],'status':'open','user':trade['user']}))
                    if len(trades)>0:
                        if trade['position']=='out':
                            trade['position']='in'
                        #trade['position']='in'
                    #if len(trades)==0:
                    trade['decision']='intrade'
                    if 'Expiry1' not in trade:
                        trade['Expiry1']=trade['Expiry']
                    if trade['option_type']=='FUT':
                        trade['Expiry']=trade['Expiry1']
                    if trade['status']=='opened':
                        if trade['method']:
                            if trade['status']=='opened':
                                if  len(self.dataframes[symbol]) >0:#.empty:
                                    tf='1m'
                                    tf=trade['timeframe']
                                    df=self.dataframes[symbol].iloc[-self.candleswitch[tf]:]
                                    df['date']=pd.to_datetime(df['time'],format='%d-%m-%Y %H:%M:%S')#+pd.to_timedelta(1,'minutes')
                                    df['dates']=df['date'].dt.date
                                    df.set_index('date', inplace = True)
                                    if trade['symbol']=='CRUDEOIL':
                                        df=df.between_time('8:59', '23:55')
                                    else:
                                        df=df.between_time('9:14', '15:30')
                                    gp = df.groupby('dates')
                                    dfList = []
                                    for k, res in gp:
                                        resampledf = res.resample('{}T'.format(self.timeswitch[tf]), origin='start').agg({'open': 'first', 
                                                                       'high': 'max', 
                                                                     'low': 'min', 
                                                                     'close': 'last','volume':'sum'})
                                        resampledf.reset_index(inplace=True)
                                        dfList.append(resampledf)
                                    df1 = pd.concat(dfList,ignore_index = True)
                                    df=df.reset_index()
                                    lasttimedate=df1['date'].iloc[-1]+pd.to_timedelta(int(self.timeswitch[tf])-1,'minutes')
                                    if lasttimedate==df['date'].iloc[-1]:
                                        df1=df1
                                    else:
                                        df1=df1.iloc[:-1]
                                    Signal=0
                                    df1['TopCount'] = 0
                                    df1['BotCount'] = 0
                                    df1['TopFractals'] = np.nan
                                    df1['BotFractals'] = np.nan
                                    
                                    df1=alligatormain(df1)

                                    df1['TopFractals'].fillna(method='ffill', inplace=True)
                                    df1['BotFractals'].fillna(method='ffill', inplace=True)


                                    df1['bullishTrend2'] = (df1['close'] > df1['Jaw']) & (df1['close'] > df1['Teeth']) & (df1['close'] > df1['Lips'])
                                    df1['bearishTrend2'] = (df1['close'] < df1['Jaw']) & (df1['close'] < df1['Teeth']) & (df1['close'] < df1['Lips'])
                                    df1['buysl']=df1['close'] < df1['Teeth']
                                    df1['sellsl']=df1['close'] > df1['Teeth']
                                    
                                    df1['buySignal'] = np.where( (df1['TopFractals']==df1['TopFractals'].shift(1))&(df1['close'].shift(1) < df1['TopFractals']) & (df1['close'] > df1['TopFractals']) & (df1['bullishTrend2']==True) & (df1['Lips']<df1['open'])& (df1['Jaw']<df1['open'])& (df1['Teeth']<df1['open']),0,1)
                                    df1['sellSignal'] = np.where( (df1['BotFractals'].shift(1)== df1['BotFractals'])&(df1['close'].shift(1) > df1['BotFractals']) & (df1['close'] < df1['BotFractals']) & (df1['bearishTrend2']==True) & (df1['Lips']>df1['open'])& (df1['Jaw']>df1['open'])& (df1['Teeth']>df1['open']),0,1)
                                    if symbol not in list(self.fractalbreakoutexit.keys()):
                                        self.fractalbreakoutexit[symbol]=False
                                
                                    if symbol not in list(self.fractalbreakoutexitsell.keys()):
                                        self.fractalbreakoutexitsell[symbol]=False
                                    self.fractalbreakoutexit[symbol]=df1['buysl'].iloc[-1]
                                    self.fractalbreakoutexitsell[symbol]=df1['sellsl'].iloc[-1]

                                    #print(df1)
                        if  trade['position']=='out' and trade['status']=='opened':
                            
                                #self.strategy_collection.update_one({'botcode': trade['botcode'],'user':trade['user']}, {'$set': {'position':'out'} })
                                Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                                positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                                if Intraday or positional or self.testmode:

                                    if trade['method']:
                                        if trade['direction_type']=='Up Side':
                                            if df1['buySignal'].iloc[-1]==0 and df1['buySignal'].iloc[-2]==1:
                                                if trade['BSmode']:
                                                    Signal=1
                                                    #print('cond1')
                                                    if trade['option_type']=='CE':
                                                        self.OBUY(trade,"CE",Signal)
                                                        
                                                    elif trade['option_type']=='PE':
                                                        self.OBUY(trade,"PE",Signal)

                                                    elif trade['option_type']=='FUT':
                                                        print('con1')
                                                        self.FBUY(trade,"BUY",Signal)
                                                else:
                                                    if trade['option_type']=='CE':
                                                        #print(trade)
                                                        Signal=-1
                                                        self.OSELL(trade,"CE",Signal)
                                                        
                                                    elif trade['option_type']=='PE':
                                                        #print(trade)
                                                        Signal=-1
                                                        self.OSELL(trade,"PE",Signal)
                                                    elif trade['option_type']=='FUT':
                                                        Signal=1
                                                        #self.FBUY(trade,"BUY",Signal)
                                                        self.FBUY(trade,"BUY",Signal)
                                        else:
                                            if df1['sellSignal'].iloc[-1]==0 and df1['sellSignal'].iloc[-2]==1:
                                                if trade['BSmode']:
                                                    Signal=1
                                                    if trade['option_type']=='CE':
                                                        self.OBUY(trade,"CE",Signal)
                                                        
                                                    elif trade['option_type']=='PE':
                                                        Signal=1

                                                        self.OBUY(trade,"PE",Signal)
                                                    elif trade['option_type']=='FUT':
                                                        Signal=1
                                                        #self.FBUY(trade,"BUY",Signal)
                                                        self.FSELL(trade,"SELL",Signal)
                                                else:
                                                    if trade['option_type']=='CE':
                                                        #print(trade)
                                                        Signal=1
                                                        self.OSELL(trade,"CE",Signal)
                                                        
                                                    elif trade['option_type']=='PE':
                                                        #print(trade)
                                                        Signal=1
                                                        self.OSELL(trade,"PE",Signal)
                                                    elif trade['option_type']=='FUT':
                                                        Signal=1
                                                        #self.FBUY(trade,"BUY",Signal)
                                                        self.FSELL(trade,"SELL",Signal)
                                    else:
                                        if trade['trigger_price']!=0:
                                            if trade['BSmode']:
                                                if trade['comparator_type'] == '>=' and trade['direction_type']=='Up Side':
                                                    Signal=1
                                                    #print('cond1')
                                                    if trade['option_type']=='CE' and trade['trigger_price']> self.prices[symbol]:
                                                        self.OBUY(trade,"CE",Signal)
                                                        
                                                    elif trade['option_type']=='PE' and trade['trigger_price']> self.prices[symbol]:
                                                        self.OBUY(trade,"PE",Signal)

                                                    elif trade['option_type']=='FUT'  and trade['trigger_price']> self.prices[symbol]:
                                                        print('con1')
                                                        self.FBUY(trade,"BUY",Signal)
                                        
                                                if trade['comparator_type'] == '>=' and trade['direction_type']=='Dn Side':
                                                    Signal=1
                                                    if trade['option_type']=='CE'  and trade['trigger_price']< self.prices[symbol]:
                                                        self.OBUY(trade,"CE",Signal)
                                                        
                                                    elif trade['option_type']=='PE' and  trade['trigger_price']< self.prices[symbol]:
                                                        Signal=1

                                                        self.OBUY(trade,"PE",Signal)
                                                    elif trade['option_type']=='FUT' and  trade['trigger_price']< self.prices[symbol]:
                                                        Signal=1
                                                        #self.FBUY(trade,"BUY",Signal)
                                                        self.FSELL(trade,"SELL",Signal)

                                                if trade['comparator_type'] == '<=' and trade['direction_type']=='Up Side':
                                                    if trade['option_type']=='CE' and  trade['trigger_price'] > self.prices[symbol]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OBUY(trade,"CE",Signal)
                                                    elif trade['option_type']=='PE' and  trade['trigger_price'] > self.prices[symbol]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OBUY(trade,"PE",Signal)
                                                    elif trade['option_type']=='FUT' and  trade['trigger_price'] > self.prices[symbol]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.FBUY(trade,"BUY",Signal)

                                                if trade['comparator_type'] == '<=' and trade['direction_type']=='Dn Side':

                                                    #print('cond4')
                                                    if trade['option_type']=='CE' and  trade['trigger_price']> self.prices[symbol]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OBUY(trade,"CE",Signal)
                                                        
                                                    elif trade['option_type']=='PE' and  trade['trigger_price']> self.prices[symbol]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OBUY(trade,"PE",Signal)

                                                    elif trade['option_type']=='FUT' and  trade['trigger_price']> self.prices[symbol]:
                                                        Signal=1
                                                        #self.FBUY(trade,"BUY",Signal)
                                                        self.FSELL(trade,"SELL",Signal)
                                            else:
                                                if trade['comparator_type'] == '>=' and trade['direction_type']=='Up Side':

                                                    #print('cond5')
                                                    if trade['option_type']=='CE' and  trade['trigger_price']< self.prices[symbol]:
                                                        #print(trade)
                                                        Signal=-1
                                                        self.OSELL(trade,"CE",Signal)
                                                        
                                                    elif trade['option_type']=='PE' and  trade['trigger_price']< self.prices[symbol]:
                                                        #print(trade)
                                                        Signal=-1
                                                        self.OSELL(trade,"PE",Signal)
                                                    elif trade['option_type']=='FUT' and  trade['trigger_price']< self.prices[symbol]:
                                                        Signal=1
                                                        #self.FBUY(trade,"BUY",Signal)
                                                        self.FBUY(trade,"BUY",Signal)


                                                if trade['comparator_type'] == '>=' and trade['direction_type']=='Dn Side':

                                                    #print('cond6')
                                                    if trade['option_type']=='CE' and  trade['trigger_price']< self.prices[symbol]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OSELL(trade,"CE",Signal)
                                                        
                                                    elif trade['option_type']=='PE' and  trade['trigger_price']< self.prices[symbol]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OSELL(trade,"PE",Signal)
                                                    elif trade['option_type']=='FUT' and  trade['trigger_price']< self.prices[symbol]:
                                                        Signal=1
                                                        #self.FBUY(trade,"BUY",Signal)
                                                        self.FSELL(trade,"SELL",Signal)

                                                if trade['comparator_type'] == '<=' and trade['direction_type']=='Up Side':

                                                    #print('cond7')
                                                    if trade['option_type']=='CE' and  trade['trigger_price']> self.prices[symbol]:
                                                        #print(trade)
                                                        Signal=-1
                                                        self.OSELL(trade,"CE",Signal)
                                                        
                                                    elif trade['option_type']=='PE'  and  trade['trigger_price']> self.prices[symbol]:
                                                        #print(trade)
                                                        Signal=-1
                                                        self.OSELL(trade,"PE",Signal)
                                                    elif trade['option_type']=='FUT' and  trade['trigger_price']> self.prices[symbol]:
                                                        Signal=1
                                                        #self.FBUY(trade,"BUY",Signal)
                                                        self.FBUY(trade,"BUY",Signal)

                                                if trade['comparator_type'] == '<=' and trade['direction_type']=='Dn Side':

                                                    #print('cond8')
                                                    if trade['option_type']=='CE'  and  trade['trigger_price']> self.prices[symbol]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OSELL(trade,"CE",Signal)
                                                        
                                                    elif trade['option_type']=='PE' and  trade['trigger_price']> self.prices[symbol]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OSELL(trade,"PE",Signal)
                                                    elif trade['option_type']=='FUT' and  trade['trigger_price']> self.prices[symbol]:
                                                        Signal=1
                                                        #self.FBUY(trade,"BUY",Signal)
                                                        self.FSELL(trade,"SELL",Signal)
                                
                                    #self.strategy_collection.update_one({'botname': trade['botname']}, {'$set': {'position':'out'} })

                    if trade['position']=='in':
                        #print(trade)
                        if trade['BSmode']:
                            if 'FUT' == trade['option_type']:
                                self.FOEEXIT(trade)
                            else:
                                self.OEBUYEXIT(trade)

                    
            except Exception as e:
                print(f"Error in FRACTALORDER: {e} {trade}")    
    def FRACTALNUBIAORDER(self,trade):
        #signal-1 for buy -1 for sell
        if self.testmode or ((trade['user'] in self.userloggedin) and (datetime.date.today().weekday() < self.marketdays)):
                #try:
                if trade:
                    symbol=trade['symbol']
                    if symbol in ['BANKNIFTY','NIFTY','FINNIFTY','MIDCPNIFTY']:
                        symbol=symbol+'-I'
                    trades=list(self.opositions_collection.find({'botcode':trade['botcode'],'status':'open','user':trade['user']}))
                    if len(trades)>0:
                        if trade['position']=='out':
                            trade['position']='in'
                        #trade['position']='in'
                    #if len(trades)==0:
                    #print(' thank uy 4353534')
                    #print(trade)
                    #print('ccccccccccccccccc')
                    df1=pd.DataFrame()
                    #print(self.shoonya.keys())
                    trade['decision']='intrade'
                    if 'Expiry1' not in trade:
                        trade['Expiry1']=trade['Expiry']
                    if trade['option_type']=='FUT':
                        trade['Expiry']=trade['Expiry1']
                    if True:#trade['status']=='opened':
                        if trade['method']:
                            if trade['status']=='opened':
                                #print(self.dataframes['SILVERM'])
                                if  len(self.dataframes[symbol]) >0:#.empty:

                                    tf='1m'
                                    tf=trade['timeframe']
                                    df=self.dataframes[symbol].iloc[-self.candleswitch[tf]:]
                                    df['date']=pd.to_datetime(df['time'],format='%d-%m-%Y %H:%M:%S')#+pd.to_timedelta(1,'minutes')
                                    df['dates']=df['date'].dt.date
                                    df.set_index('date', inplace = True)
                                    if trade['symbol'] in self.Mcxlist:
                                        df=df.between_time('8:59', '23:55')
                                    else:
                                        df=df.between_time('9:14', '15:30')
                                    gp = df.groupby('dates')
                                    dfList = []
                                    for k, res in gp:
                                        resampledf = res.resample('{}T'.format(self.timeswitch[tf]), origin='start').agg({'open': 'first', 
                                                                       'high': 'max', 
                                                                     'low': 'min', 
                                                                     'close': 'last','volume':'sum'})
                                        resampledf.reset_index(inplace=True)
                                        dfList.append(resampledf)
                                    df1 = pd.concat(dfList,ignore_index = True)
                                    df=df.reset_index()

                                    lasttimedate=df1['date'].iloc[-1]+pd.to_timedelta(int(self.timeswitch[tf])-1,'minutes')
                                    #FNOprint(df1)
                                    if lasttimedate==df['date'].iloc[-1]:
                                        df1=df1
                                    else:
                                        df1=df1.iloc[:-1]
                                    #print(df1)
                                    Signal=0
                                    cvd_period = 21
                                    n = 2
                                    df1=nubia_indicator(df1)
                                    df1=calculate_cvd(df1,cvd_period)
                                    df1=calculate_fractals(df1)

                                    
                                    df1['buySignal'] = np.where((df1['fractaldir']==1)&(df1['ma1_trend']==0) &((df1['dirlagspan']=='up')),0,1)#np.where( (df1['TopFractals']==df1['TopFractals'].shift(1))&(df1['close'].shift(1) < df1['TopFractals']) & (df1['close'] > df1['TopFractals']) & (df1['bullishTrend2']==True) & (df1['Lips']<df1['open'])& (df1['Jaw']<df1['open'])& (df1['Teeth']<df1['open']),0,1)
                                    #df1['buySignal'].iloc[-1]=0
                                    df1['sellSignal'] =np.where((df1['fractaldir']==-1)&(df1['ma1_trend']==1) &((df1['dirlagspan']=='dn')),0,1) #np.where( (df1['BotFractals'].shift(1)== df1['BotFractals'])&(df1['close'].shift(1) > df1['BotFractals']) & (df1['close'] < df1['BotFractals']) & (df1['bearishTrend2']==True) & (df1['Lips']>df1['open'])& (df1['Jaw']>df1['open'])& (df1['Teeth']>df1['open']),0,1)


                                    #print(df1)
                                    #print('hhhhhhhhhhhhhhh')
                        #print('trade datckeck')
                        if trade['position']=='in':
                            #print(trade)
                            if trade['BSmode']:
                                Signal=False
                                if 'fractaldir' in list(df1.columns):
                                    if trade['direction_type']=='Up Side':
                                        Signal=df1['fractaldir'].iloc[-1]==-1
                                    else:
                                        Signal=df1['fractaldir'].iloc[-1]==1

                                if 'FUT' == trade['option_type']:
                                    self.FNOEEXIT(trade,Signal)
                                else:
                                    self.ONEBUYEXIT(trade,Signal)
                        #print('jhjhjhjhjhjhjhjhjhjhjh')
                        if  trade['position']=='out' and trade['status']=='opened':
                            
                                #self.strategy_collection.update_one({'botcode': trade['botcode'],'user':trade['user']}, {'$set': {'position':'out'} })
                                Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                                positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                                if Intraday or positional or self.testmode:

                                    if trade['method']:
                                        if trade['direction_type']=='Up Side':
                                            if df1['buySignal'].iloc[-1]==0 and df1['buySignal'].iloc[-2]==1:
                                                if trade['trigger_price']!=0:
                                                    if trade['comparator_type'] == '>=' and trade['direction_type']=='Up Side' and trade['trigger_price']> self.prices[symbol]:
                                                        sig=True
                                                    elif trade['comparator_type'] == '<=' and trade['direction_type']=='Up Side' and  trade['trigger_price'] < self.prices[symbol]:
                                                        sig=True
                                                else:
                                                    sig=True
                                                if sig:
                                                    if trade['BSmode']:
                                                        Signal=1
                                                        #print('cond1')
                                                        if trade['option_type']=='CE':
                                                            self.OBUY(trade,"CE",Signal)
                                                            
                                                        elif trade['option_type']=='PE':
                                                            self.OBUY(trade,"PE",Signal)

                                                        elif trade['option_type']=='FUT':
                                                            print('con1')
                                                            self.FBUY(trade,"BUY",Signal)
                                                    else:
                                                        if trade['option_type']=='CE':
                                                            #print(trade)
                                                            Signal=-1
                                                            self.OSELL(trade,"CE",Signal)
                                                            
                                                        elif trade['option_type']=='PE':
                                                            #print(trade)
                                                            Signal=-1
                                                            self.OSELL(trade,"PE",Signal)
                                                        elif trade['option_type']=='FUT':
                                                            Signal=1
                                                            #self.FBUY(trade,"BUY",Signal)
                                                            self.FBUY(trade,"BUY",Signal)
                                        else:
                                            if df1['sellSignal'].iloc[-1]==0 and df1['sellSignal'].iloc[-2]==1:
                                                if trade['trigger_price']!=0:
                                                    if trade['comparator_type'] == '>=' and trade['direction_type']=='Dn Side' and trade['trigger_price']< self.prices[symbol]:
                                                        sig=True
                                                    if trade['comparator_type'] == '<=' and trade['direction_type']=='Dn Side' and  trade['trigger_price']> self.prices[symbol]:
                                                        sig=True
                                                    #print('cond4')
                                                else:
                                                    sig=True
                                                if sig:
                                                    if trade['BSmode']:
                                                        Signal=1
                                                        if trade['option_type']=='CE':
                                                            self.OBUY(trade,"CE",Signal)
                                                            
                                                        elif trade['option_type']=='PE':
                                                            Signal=1

                                                            self.OBUY(trade,"PE",Signal)
                                                        elif trade['option_type']=='FUT':
                                                            Signal=1
                                                            #self.FBUY(trade,"BUY",Signal)
                                                            self.FSELL(trade,"SELL",Signal)
                                                    else:
                                                        if trade['option_type']=='CE':
                                                            #print(trade)
                                                            Signal=1
                                                            self.OSELL(trade,"CE",Signal)
                                                            
                                                        elif trade['option_type']=='PE':
                                                            #print(trade)
                                                            Signal=1
                                                            self.OSELL(trade,"PE",Signal)
                                                        elif trade['option_type']=='FUT':
                                                            Signal=1
                                                            #self.FBUY(trade,"BUY",Signal)
                                                            self.FSELL(trade,"SELL",Signal)
                                    else:
                                        if trade['trigger_price']!=0 and not trade['method']:
                                            if trade['BSmode']:
                                                if trade['comparator_type'] == '>=' and trade['direction_type']=='Up Side':
                                                    Signal=1
                                                    #print('cond1')
                                                    if trade['option_type']=='CE' and trade['trigger_price']< self.prices[symbol]:
                                                        self.OBUY(trade,"CE",Signal)
                                                        
                                                    elif trade['option_type']=='PE' and trade['trigger_price']< self.prices[symbol]:
                                                        self.OBUY(trade,"PE",Signal)

                                                    elif trade['option_type']=='FUT'  and trade['trigger_price']< self.prices[symbol]:
                                                        print('con1')
                                                        self.FBUY(trade,"BUY",Signal)
                                        
                                                if trade['comparator_type'] == '>=' and trade['direction_type']=='Dn Side':
                                                    Signal=1
                                                    if trade['option_type']=='CE'  and trade['trigger_price']< self.prices[symbol]:
                                                        self.OBUY(trade,"CE",Signal)
                                                        
                                                    elif trade['option_type']=='PE' and  trade['trigger_price']< self.prices[symbol]:
                                                        Signal=1

                                                        self.OBUY(trade,"PE",Signal)
                                                    elif trade['option_type']=='FUT' and  trade['trigger_price']< self.prices[symbol]:
                                                        Signal=1
                                                        #self.FBUY(trade,"BUY",Signal)
                                                        self.FSELL(trade,"SELL",Signal)

                                                if trade['comparator_type'] == '<=' and trade['direction_type']=='Up Side':
                                                    if trade['option_type']=='CE' and  trade['trigger_price'] > self.prices[symbol]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OBUY(trade,"CE",Signal)
                                                    elif trade['option_type']=='PE' and  trade['trigger_price'] > self.prices[symbol]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OBUY(trade,"PE",Signal)
                                                    elif trade['option_type']=='FUT' and  trade['trigger_price'] > self.prices[symbol]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.FBUY(trade,"BUY",Signal)

                                                if trade['comparator_type'] == '<=' and trade['direction_type']=='Dn Side':

                                                    if trade['option_type']=='CE' and  trade['trigger_price']> self.prices[symbol]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OBUY(trade,"CE",Signal)
                                                        
                                                    elif trade['option_type']=='PE' and  trade['trigger_price']> self.prices[symbol]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OBUY(trade,"PE",Signal)

                                                    elif trade['option_type']=='FUT' and  trade['trigger_price']> self.prices[symbol]:
                                                        Signal=1
                                                        #self.FBUY(trade,"BUY",Signal)
                                                        self.FSELL(trade,"SELL",Signal)
                                            else:
                                                if trade['comparator_type'] == '>=' and trade['direction_type']=='Up Side':

                                                    #print('cond5')
                                                    if trade['option_type']=='CE' and  trade['trigger_price'] <self.prices[symbol]:
                                                        #print(trade)
                                                        Signal=-1
                                                        self.OSELL(trade,"CE",Signal)
                                                        
                                                    elif trade['option_type']=='PE' and  trade['trigger_price']< self.prices[symbol]:
                                                        #print(trade)
                                                        Signal=-1
                                                        self.OSELL(trade,"PE",Signal)
                                                    elif trade['option_type']=='FUT' and  trade['trigger_price']< self.prices[symbol]:
                                                        Signal=1
                                                        #self.FBUY(trade,"BUY",Signal)
                                                        self.FBUY(trade,"BUY",Signal)


                                                if trade['comparator_type'] == '>=' and trade['direction_type']=='Dn Side':

                                                    #print('cond6')
                                                    if trade['option_type']=='CE' and  trade['trigger_price']< self.prices[symbol]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OSELL(trade,"CE",Signal)
                                                        
                                                    elif trade['option_type']=='PE' and  trade['trigger_price']< self.prices[symbol]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OSELL(trade,"PE",Signal)
                                                    elif trade['option_type']=='FUT' and  trade['trigger_price']< self.prices[symbol]:
                                                        Signal=1
                                                        #self.FBUY(trade,"BUY",Signal)
                                                        self.FSELL(trade,"SELL",Signal)

                                                if trade['comparator_type'] == '<=' and trade['direction_type']=='Up Side':

                                                    #print('cond7')
                                                    if trade['option_type']=='CE' and  trade['trigger_price']> self.prices[symbol]:
                                                        #print(trade)
                                                        Signal=-1
                                                        self.OSELL(trade,"CE",Signal)
                                                        
                                                    elif trade['option_type']=='PE'  and  trade['trigger_price']> self.prices[symbol]:
                                                        #print(trade)
                                                        Signal=-1
                                                        self.OSELL(trade,"PE",Signal)
                                                    elif trade['option_type']=='FUT' and  trade['trigger_price']> self.prices[symbol]:
                                                        Signal=1
                                                        #self.FBUY(trade,"BUY",Signal)
                                                        self.FBUY(trade,"BUY",Signal)

                                                if trade['comparator_type'] == '<=' and trade['direction_type']=='Dn Side':

                                                    #print('cond8')
                                                    if trade['option_type']=='CE'  and  trade['trigger_price']> self.prices[symbol]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OSELL(trade,"CE",Signal)
                                                        
                                                    elif trade['option_type']=='PE' and  trade['trigger_price']> self.prices[symbol]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OSELL(trade,"PE",Signal)
                                                    elif trade['option_type']=='FUT' and  trade['trigger_price']> self.prices[symbol]:
                                                        Signal=1
                                                        #self.FBUY(trade,"BUY",Signal)
                                                        self.FSELL(trade,"SELL",Signal)
                                
                                    #self.strategy_collection.update_one({'botname': trade['botname']}, {'$set': {'position':'out'} })

                        #print('ggggggggggggggggggggggggggg')

                    
                #except Exception as e:
                #print(f"Error in FRACTALNUBIAORDER: {e} ") 


    def FRACTALNUBIATIMEORDER(self,trade):
        #signal-1 for buy -1 for sell
        if self.testmode or ((trade['user'] in self.userloggedin) and (datetime.date.today().weekday() < self.marketdays)):
            try:
                if trade:
                    symbol=trade['symbol']
                    if 'timetowait' not in list(trade.keys()):
                        trade['timetowait']=int(datetime.datetime.now().timestamp())
                    if symbol in ['BANKNIFTY','NIFTY','FINNIFTY','MIDCPNIFTY']:
                        symbol=symbol+'-I'
                    trades=list(self.opositions_collection.find({'botcode':trade['botcode'],'status':'open','user':trade['user']}))
                    if len(trades)>0:
                        if trade['position']=='out':
                            trade['position']='in'
                        #trade['position']='in'
                    #if len(trades)==0:
                    #print(' thank uy')
                    #print(trade)
                    #print('cha acha')
                    df1=pd.DataFrame()
                    #print(self.shoonya.keys())
                    trade['decision']='intrade'
                    if 'Expiry1' not in trade:
                        trade['Expiry1']=trade['Expiry']
                    if trade['option_type']=='FUT':
                        trade['Expiry']=trade['Expiry1']
                    if True:#trade['status']=='opened':
                        if 'None' not in trade['method']:
                            if trade['status']=='opened':
                                #print(self.dataframes['SILVERM'])
                                if  len(self.dataframes[symbol]) >0:#.empty:

                                    tf='1m'
                                    tf=trade['timeframe']

                                    if 'On Spot' in trade['trigger_type']:
                                        symb=trade['symbol']
                                    else:
                                        symb=symbol
                                    df=self.dataframes[symb].iloc[-self.candleswitch[tf]:]
                                    #print(df)
                                    #print(self.dataframes.keys())
                                    #print(symbol)
                                    #print(df.tail(5))
                                    #print(self.tok_symbols)
                                    #print(self.symbols_tok)
                                    #print('ggggggggggggggggggttttttttttttttttttttttttttt')
                                    #print(self.dataframes[trade['symbol']])
                                    df['date']=pd.to_datetime(df['time'],format='%d-%m-%Y %H:%M:%S')#+pd.to_timedelta(1,'minutes')
                                    df['dates']=df['date'].dt.date
                                    df.set_index('date', inplace = True)
                                    if trade['symbol'] in self.Mcxlist:
                                        df=df.between_time('8:59', '23:55')
                                    else:
                                        df=df.between_time('9:14', '15:30')
                                    gp = df.groupby('dates')
                                    dfList = []
                                    for k, res in gp:
                                        resampledf = res.resample('{}T'.format(self.timeswitch[tf]), origin='start').agg({'open': 'first', 
                                                                       'high': 'max', 
                                                                     'low': 'min', 
                                                                     'close': 'last','volume':'sum'})
                                        resampledf.reset_index(inplace=True)
                                        dfList.append(resampledf)
                                    df1 = pd.concat(dfList,ignore_index = True)
                                    df=df.reset_index()

                                    lasttimedate=df1['date'].iloc[-1]+pd.to_timedelta(int(self.timeswitch[tf])-1,'minutes')
                                    #FNOprint(df1)
                                    if lasttimedate==df['date'].iloc[-1]:
                                        df1=df1
                                    else:
                                        df1=df1.iloc[:-1]
                                    #print(df1)


                                    
                                    Signal=0
                                    cvd_period = 21
                                    n = 2
                                    
                                    df1=calculate_cvd(df1,cvd_period)
                                    df1=calculate_fractals(df1)
                                    df1=alphatrend_cal(df1)
                                    if 'On Spot' in trade['trigger_type']:
                                        df1=nubia_indicator(df1)
                                    if 'Fractal' == trade['method']:
                                        df1['buySignal'] = np.where((df1['fractaldir']==1),0,1)
                                        df1['sellSignal'] =np.where((df1['fractaldir']==-1),0,1)
                                    if 'Alpha' == trade['method']:
                                        df1['buySignal'] = np.where((df1['out']==1),0,1)
                                        df1['sellSignal'] =np.where((df1['out']==-1),0,1)
                                        #print(df1.tail())
                                    elif 'Fractal & Nubia' == trade['method']:
                                        df1['buySignal'] = np.where((df1['fractaldir']==1)&(df1['ma1_trend']==0),0,1)
                                        df1['sellSignal'] =np.where((df1['fractaldir']==-1)&(df1['ma1_trend']==1),0,1)
                                    elif 'Fractal & Alpha' == trade['method']:
                                        df1['buySignal'] = np.where((df1['fractaldir']==1)&(df1['out']==1),0,1)
                                        df1['sellSignal'] =np.where((df1['fractaldir']==-1)&(df1['out']==-1),0,1)
                                    elif 'Fractal & Nubia & Laggingspan' == trade['method']:
                                        df1['buySignal'] = np.where((df1['fractaldir']==1)&(df1['ma1_trend']==0) &((df1['dirlagspan']=='up')),0,1)
                                        df1['sellSignal'] =np.where((df1['fractaldir']==-1)&(df1['ma1_trend']==1) &((df1['dirlagspan']=='dn')),0,1)
                                    elif 'Fractal & Nubia & (Laggingspan & Cvd)' == trade['method']:
                                        df1['buySignal'] = np.where((df1['fractaldir']==1)&(df1['ma1_trend']==0) &((df1['dirlagspan']=='up') &(df1['cvd']>0)),0,1)
                                        df1['sellSignal'] =np.where((df1['fractaldir']==-1)&(df1['ma1_trend']==1) &((df1['dirlagspan']=='dn')&(df1['cvd']<0)),0,1)
                                            
                                    elif 'Fractal & Nubia & (Laggingspan | Cvd)' == trade['method']:
                                        df1['buySignal'] = np.where((df1['fractaldir']==1)&(df1['ma1_trend']==0) &((df1['dirlagspan']=='up') |(df1['cvd']>0)),0,1)
                                        df1['sellSignal'] =np.where((df1['fractaldir']==-1)&(df1['ma1_trend']==1) &((df1['dirlagspan']=='dn')|(df1['cvd']<0)),0,1)
                                          
                                    #print(df1)
                                    #print('hhhhhhhhhhhhhhh')
                        if trade['position']=='in':
                            #print(trade)
                            Signal=False
                            if trade['BSmode']:
                                
                                if 'fractaldir' in list(df1.columns):
                                    if trade['direction_type']=='Up Side':
                                        Signal=(df1['fractaldir'].iloc[-1]==-1) or (df1['out'].iloc[-1]==-1)
                                    else:
                                        Signal=df1['fractaldir'].iloc[-1]==1 or (df1['out'].iloc[-1]==1)

                            if 'FUT' == trade['option_type']:
                                self.FNOEEXIT(trade,Signal)
                            else:
                                self.ONEBUYEXIT(trade,Signal)
                        #print('jhjhjhjhjhjhjhjhjhjhjh')
                        if  trade['position']=='out' and trade['status']=='opened' and (datetime.datetime.now().time()>datetime.datetime.strptime(trade['afterentrytime'], '%H:%M').time()):
                            
                                Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                                positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                                if Intraday or positional or self.testmode:
                                    if 'None' not in trade['method']:
                                        if trade['direction_type']=='Up Side':
                                            if df1['buySignal'].iloc[-1]==0:# and df1['buySignal'].iloc[-2]==1 :
                                                if trade['trigger_price']!=0:
                                                    if trade['comparator_type'] == '>=' and trade['direction_type']=='Up Side' and trade['trigger_price']> self.prices[trade['symbol']]:
                                                        sig=True
                                                    elif trade['comparator_type'] == '<=' and trade['direction_type']=='Up Side' and  trade['trigger_price'] < self.prices[trade['symbol']]:
                                                        sig=True
                                                else:
                                                    sig=True
                                                if sig:
                                                    if trade['BSmode']:
                                                        Signal=1
                                                        #print('cond1')
                                                        if trade['option_type']=='CE':
                                                            self.OBUY(trade,"CE",Signal)
                                                            
                                                        elif trade['option_type']=='PE':
                                                            self.OBUY(trade,"PE",Signal)

                                                        elif trade['option_type']=='FUT':
                                                            print('con1')
                                                            self.FBUY(trade,"BUY",Signal)
                                                    else:
                                                        if trade['option_type']=='CE':
                                                            #print(trade)
                                                            Signal=-1
                                                            self.OSELL(trade,"CE",Signal)
                                                            
                                                        elif trade['option_type']=='PE':
                                                            #print(trade)
                                                            Signal=-1
                                                            self.OSELL(trade,"PE",Signal)
                                                        elif trade['option_type']=='FUT':
                                                            Signal=1
                                                            #self.FBUY(trade,"BUY",Signal)
                                                            self.FBUY(trade,"BUY",Signal)
                                        else:
                                            if df1['sellSignal'].iloc[-1]==0:# and df1['sellSignal'].iloc[-2]==1:
                                                if trade['trigger_price']!=0:
                                                    if trade['comparator_type'] == '>=' and trade['direction_type']=='Dn Side' and trade['trigger_price']< self.prices[trade['symbol']]:
                                                        sig=True
                                                    if trade['comparator_type'] == '<=' and trade['direction_type']=='Dn Side' and  trade['trigger_price']> self.prices[trade['symbol']]:
                                                        sig=True
                                                    #print('cond4')
                                                else:
                                                    sig=True
                                                if sig:
                                                    if trade['BSmode']:
                                                        Signal=1
                                                        if trade['option_type']=='CE':
                                                            self.OBUY(trade,"CE",Signal)
                                                            
                                                        elif trade['option_type']=='PE':
                                                            Signal=1

                                                            self.OBUY(trade,"PE",Signal)
                                                        elif trade['option_type']=='FUT':
                                                            Signal=1
                                                            #self.FBUY(trade,"BUY",Signal)
                                                            self.FSELL(trade,"SELL",Signal)
                                                    else:
                                                        if trade['option_type']=='CE':
                                                            #print(trade)
                                                            Signal=1
                                                            self.OSELL(trade,"CE",Signal)
                                                            
                                                        elif trade['option_type']=='PE':
                                                            #print(trade)
                                                            Signal=1
                                                            self.OSELL(trade,"PE",Signal)
                                                        elif trade['option_type']=='FUT':
                                                            Signal=1
                                                            #self.FBUY(trade,"BUY",Signal)
                                                            self.FSELL(trade,"SELL",Signal)
                                    else:
                                        if trade['trigger_price']!=0 and 'None' in trade['method']:
                                            if trade['BSmode']:
                                                if trade['comparator_type'] == '>=' and trade['direction_type']=='Up Side':
                                                    Signal=1
                                                    #print('cond1')
                                                    if trade['option_type']=='CE' and trade['trigger_price']< self.prices[trade['symbol']]:
                                                        self.OBUY(trade,"CE",Signal)
                                                        
                                                    elif trade['option_type']=='PE' and trade['trigger_price']< self.prices[trade['symbol']]:
                                                        self.OBUY(trade,"PE",Signal)

                                                    elif trade['option_type']=='FUT'  and trade['trigger_price']< self.prices[trade['symbol']]:
                                                        print('con1')
                                                        self.FBUY(trade,"BUY",Signal)
                                        
                                                if trade['comparator_type'] == '>=' and trade['direction_type']=='Dn Side':
                                                    Signal=1
                                                    if trade['option_type']=='CE'  and trade['trigger_price']< self.prices[trade['symbol']]:
                                                        self.OBUY(trade,"CE",Signal)
                                                        
                                                    elif trade['option_type']=='PE' and  trade['trigger_price']< self.prices[trade['symbol']]:
                                                        Signal=1

                                                        self.OBUY(trade,"PE",Signal)
                                                    elif trade['option_type']=='FUT' and  trade['trigger_price']< self.prices[trade['symbol']]:
                                                        Signal=1
                                                        #self.FBUY(trade,"BUY",Signal)
                                                        self.FSELL(trade,"SELL",Signal)

                                                if trade['comparator_type'] == '<=' and trade['direction_type']=='Up Side':

                                                    if trade['option_type']=='CE' and  float(trade['trigger_price']) > self.prices[trade['symbol']]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OBUY(trade,"CE",Signal)
                                                    elif trade['option_type']=='PE' and  float(trade['trigger_price']) > self.prices[trade['symbol']]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OBUY(trade,"PE",Signal)
                                                    elif trade['option_type']=='FUT' and  float(trade['trigger_price']) > self.prices[trade['symbol']]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.FBUY(trade,"BUY",Signal)

                                                if trade['comparator_type'] == '<=' and trade['direction_type']=='Dn Side':
                                                    #print('thnwkkk')
                                                    #print(trade)
                                                    if trade['option_type']=='CE' and  trade['trigger_price']> self.prices[trade['symbol']]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OBUY(trade,"CE",Signal)
                                                        
                                                    elif trade['option_type']=='PE' and  trade['trigger_price']> self.prices[trade['symbol']]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OBUY(trade,"PE",Signal)

                                                    elif trade['option_type']=='FUT' and  trade['trigger_price']> self.prices[trade['symbol']]:
                                                        Signal=1
                                                        #self.FBUY(trade,"BUY",Signal)
                                                        self.FSELL(trade,"SELL",Signal)
                                            else:
                                                if trade['comparator_type'] == '>=' and trade['direction_type']=='Up Side':

                                                    #print('cond5')
                                                    if trade['option_type']=='CE' and  trade['trigger_price'] <self.prices[trade['symbol']]:
                                                        #print(trade)
                                                        Signal=-1
                                                        self.OSELL(trade,"CE",Signal)
                                                        
                                                    elif trade['option_type']=='PE' and  trade['trigger_price']< self.prices[trade['symbol']]:
                                                        #print(trade)
                                                        Signal=-1
                                                        self.OSELL(trade,"PE",Signal)
                                                    elif trade['option_type']=='FUT' and  trade['trigger_price']< self.prices[trade['symbol']]:
                                                        Signal=1
                                                        #self.FBUY(trade,"BUY",Signal)
                                                        self.FBUY(trade,"BUY",Signal)


                                                if trade['comparator_type'] == '>=' and trade['direction_type']=='Dn Side':

                                                    #print('cond6')
                                                    if trade['option_type']=='CE' and  trade['trigger_price']< self.prices[trade['symbol']]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OSELL(trade,"CE",Signal)
                                                        
                                                    elif trade['option_type']=='PE' and  trade['trigger_price']< self.prices[trade['symbol']]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OSELL(trade,"PE",Signal)
                                                    elif trade['option_type']=='FUT' and  trade['trigger_price']< self.prices[trade['symbol']]:
                                                        Signal=1
                                                        #self.FBUY(trade,"BUY",Signal)
                                                        self.FSELL(trade,"SELL",Signal)

                                                if trade['comparator_type'] == '<=' and trade['direction_type']=='Up Side':

                                                    #print('cond7')
                                                    if trade['option_type']=='CE' and  trade['trigger_price']> self.prices[trade['symbol']]:
                                                        #print(trade)
                                                        Signal=-1
                                                        self.OSELL(trade,"CE",Signal)
                                                        
                                                    elif trade['option_type']=='PE'  and  trade['trigger_price']> self.prices[trade['symbol']]:
                                                        #print(trade)
                                                        Signal=-1
                                                        self.OSELL(trade,"PE",Signal)
                                                    elif trade['option_type']=='FUT' and  trade['trigger_price']> self.prices[trade['symbol']]:
                                                        Signal=1
                                                        #self.FBUY(trade,"BUY",Signal)
                                                        self.FBUY(trade,"BUY",Signal)

                                                if trade['comparator_type'] == '<=' and trade['direction_type']=='Dn Side':

                                                    #print('cond8')
                                                    if trade['option_type']=='CE'  and  trade['trigger_price']> self.prices[trade['symbol']]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OSELL(trade,"CE",Signal)
                                                         
                                                    elif trade['option_type']=='PE' and  trade['trigger_price']> self.prices[trade['symbol']]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OSELL(trade,"PE",Signal)
                                                    elif trade['option_type']=='FUT' and  trade['trigger_price']> self.prices[trade['symbol']]:
                                                        Signal=1
                                                        #self.FBUY(trade,"BUY",Signal)
                                                        self.FSELL(trade,"SELL",Signal)
                                
                                    #self.strategy_collection.update_one({'botname': trade['botname']}, {'$set': {'position':'out'} })

                        #print('ggggggggggggggggggggggggggg')

                    
            except Exception as e:
                print(f"Error in FRACTALNUBIAORDER: {e} ") 



    def WMAORDER(self,trade):
        #signal-1 for buy -1 for sell
        if self.testmode or ((trade['user'] in self.userloggedin) and (datetime.date.today().weekday() < self.marketdays)):
            try:
                if trade:
                    if 'timetowait' not in list(trade.keys()):
                        trade['timetowait']=int(datetime.datetime.now().timestamp())
                    symbol=trade['symbol']
                    if symbol in ['BANKNIFTY','NIFTY','FINNIFTY','MIDCPNIFTY']:
                        symbol=symbol+'-I'
                    trades=list(self.opositions_collection.find({'botcode':trade['botcode'],'status':'open','user':trade['user']}))
                    if len(trades)>0:
                        if trade['position']=='out':
                            trade['position']='in'
                        #trade['position']='in'
                    #if len(trades)==0:
                    #print(' thank uy')
                    #print(trade)
                    #print('cha acha')
                    df1=pd.DataFrame()
                    #print(self.shoonya.keys())
                    trade['decision']='intrade'
                    if 'Expiry1' not in trade:
                        trade['Expiry1']=trade['Expiry']
                    if trade['option_type']=='FUT':
                        trade['Expiry']=trade['Expiry1']
                    if True:#trade['status']=='opened':
                        if 'None' not in trade['method']:
                            if trade['status']=='opened':
                                #print(self.dataframes['SILVERM'])
                                if  len(self.dataframes[trade['symbol']]) >0:#.empty:

                                    tf='1m'
                                    tf=trade['timeframe']

                                    if 'On Spot' in trade['trigger_type']:
                                        symb=trade['symbol']
                                    else:
                                        symb=symbol
                                    # Assuming this is part of a method in a class  
                                    # Initial DataFrame selection  
                                    df = self.dataframes[trade['symbol']].iloc[-self.candleswitch['15m']:]  

                                    # Convert time to datetime  
                                    df['date'] = pd.to_datetime(df['time'], format='%d-%m-%Y %H:%M:%S')  
                                    df['dates'] = df['date'].dt.date  
                                    #print("After creating 'dates' column - unique dates:", df['dates'].unique())  

                                    # Set index to date  
                                    df.set_index('date', inplace=True)  
                                    #print("After setting date index - index type:", df.index)  

                                    # Filter trading hours based on symbol  
                                    if trade['symbol'] in self.Mcxlist:  
                                        df = df.between_time('8:59', '23:55')  
                                    else:  
                                        df = df.between_time('9:14', '15:30')  
                                    # Resample for the current timeframe  
                                    gp = df.groupby('dates')  
                                    dfList = []  
                                    for k, res in gp:    
                                        resampledf = res.resample('{}T'.format(self.timeswitch['5m']), origin='start').agg({  
                                            'open': 'first',   
                                            'high': 'max',   
                                            'low': 'min',   
                                            'close': 'last',  
                                            'volume': 'sum'  
                                        })  
                                        resampledf.reset_index(inplace=True)  
                                        dfList.append(resampledf)  
                                    df1 = pd.concat(dfList, ignore_index=True)
                                    # Adjust last row based on time  
                                    lasttimedate = df1['date'].iloc[-1] + pd.to_timedelta(int(self.timeswitch['5m'])-1, 'minutes')
                                    #print("Last original df 
                                    if lasttimedate != df.index[-1]:  
                                        df1 = df1.iloc[:-1]  
                                    df1['WMA']=TA.WMA(df1,period=5,column='close')
                                    df1['EMA']=TA.EMA(df1,period=5,column='open')
                                    df1['wcross']=np.where(df1['WMA']>df1['EMA'],1,np.where(df1['WMA']<df1['EMA'],-1,0))
                                    # Resample for 15-minute timeframe  
                                    
                                    #gp = df.groupby('dates')  
                                    df15mList = []  
                                    for k, res in gp:    
                                        resampledf15m = res.resample('{}T'.format(self.timeswitch['15m']), origin='start').agg({  
                                            'open': 'first',   
                                            'high': 'max',   
                                            'low': 'min',   
                                            'close': 'last',  
                                            'volume': 'sum'  
                                        })  
                                        resampledf15m.reset_index(inplace=True)  
                                        df15mList.append(resampledf15m)  
                                    df15m1 = pd.concat(df15mList, ignore_index=True)  
                                    
                                    # Adjust last row for 15-minute timeframe  
                                    lasttimedate = df15m1['date'].iloc[-1] + pd.to_timedelta(int(self.timeswitch['15m'])-1, 'minutes')
                                    if lasttimedate != df.index[-1]:  
                                        df15m1 = df15m1.iloc[:-1]

                                    df15m1['WMA']=TA.WMA(df15m1,period=5,column='close')
                                    df15m1['EMA']=TA.EMA(df15m1,period=5,column='open')
                                    df15m1['wcross']=np.where(df15m1['WMA']>df15m1['EMA'],1,np.where(df15m1['WMA']<df15m1['EMA'],-1,0))

                                    # Similar checkpoints can be added for the 75-minute timeframe processing  
                                    # Resample for 75-minute timeframe  
                                    #gp = df.groupby('dates')  
                                    df75mList = []  
                                    for k, res in gp:    
                                        resampledf75m = res.resample('{}T'.format(self.timeswitch['75m']), origin='start').agg({  
                                            'open': 'first',   
                                            'high': 'max',   
                                            'low': 'min',   
                                            'close': 'last',  
                                            'volume': 'sum'  
                                        })  
                                        resampledf75m.reset_index(inplace=True)  
                                        df75mList.append(resampledf75m)  
                                    df75m1 = pd.concat(df75mList, ignore_index=True) 
                                    # Reset df75m before checking last row  

                                    # Adjust last row for 75-minute timeframe  
                                    lasttimedate = df75m1['date'].iloc[-1] + pd.to_timedelta(int(self.timeswitch['75m'])-1, 'minutes')  
                                    if lasttimedate != df.index[-1]:  
                                        df75m1 = df75m1.iloc[:-1] 
                                    df75m1['WMA']=TA.WMA(df75m1,period=5,column='close')
                                    df75m1['EMA']=TA.EMA(df75m1,period=5,column='open')
                                    df75m1['wcross']=np.where(df75m1['WMA']>df75m1['EMA'],1,np.where(df75m1['WMA']<df75m1['EMA'],-1,0))


                                    df = df.reset_index()  

                                    #& (df1['wcross'].shift(1)!=1)
                                    #& (df1['wcross'].shift(1)!=-1)
                                    if 'WMA' == trade['method']:
                                        df1['buySignal'] = np.where((df1['wcross']==1)  & (df15m1['wcross'].iloc[-1]==1)& (df75m1['wcross'].iloc[-1]==1),0,1)
                                        df1['sellSignal'] =np.where((df1['wcross']==-1) & (df15m1['wcross'].iloc[-1]==-1)& (df75m1['wcross'].iloc[-1]==-1),0,1)

                                    print(df1)
                                    #print('hhhhhhhhhhhhhhh')

                        if trade['position']=='in':
                            #print(trade)
                            Signal=False
                            if trade['BSmode']:
                                
                                if trade['direction_type']=='Up Side':
                                    Signal=(df1['wcross'].iloc[-1]==-1) 
                                else:
                                    Signal=df1['wcross'].iloc[-1]==1

                            if 'FUT' == trade['option_type']:
                                self.FNOEEXIT(trade,Signal)
                            else:
                                self.ONEBUYEXIT(trade,Signal)
                        #print('jhjhjhjhjhjhjhjhjhjhjh')
                        if  trade['position']=='out' and trade['status']=='opened' and (datetime.datetime.now().time()>datetime.datetime.strptime(trade['afterentrytime'], '%H:%M').time()) and trade['timetowait'] <= int(datetime.datetime.now().timestamp()):
                            
                                Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                                positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                                if Intraday or positional or self.testmode:
                                    if 'None' not in trade['method']:
                                        if trade['direction_type']=='Up Side':
                                            if df1['buySignal'].iloc[-1]==0:# and df1['buySignal'].iloc[-2]==1 :
                                                if trade['trigger_price']!=0:
                                                    if trade['comparator_type'] == '>=' and trade['direction_type']=='Up Side' and trade['trigger_price']> self.prices[trade['symbol']]:
                                                        sig=True
                                                    elif trade['comparator_type'] == '<=' and trade['direction_type']=='Up Side' and  trade['trigger_price'] < self.prices[trade['symbol']]:
                                                        sig=True
                                                else:
                                                    sig=True
                                                if sig:
                                                    if trade['BSmode']:
                                                        Signal=1
                                                        #print('cond1')
                                                        if trade['option_type']=='CE':
                                                            self.OBUY(trade,"CE",Signal)
                                                            
                                                        elif trade['option_type']=='PE':
                                                            self.OBUY(trade,"PE",Signal)

                                                        elif trade['option_type']=='FUT':
                                                            print('con1')
                                                            self.FBUY(trade,"BUY",Signal)
                                                    else:
                                                        if trade['option_type']=='CE':
                                                            #print(trade)
                                                            Signal=-1
                                                            self.OSELL(trade,"CE",Signal)
                                                            
                                                        elif trade['option_type']=='PE':
                                                            #print(trade)
                                                            Signal=-1
                                                            self.OSELL(trade,"PE",Signal)
                                                        elif trade['option_type']=='FUT':
                                                            Signal=1
                                                            #self.FBUY(trade,"BUY",Signal)
                                                            self.FBUY(trade,"BUY",Signal)
                                        else:
                                            if df1['sellSignal'].iloc[-1]==0:# and df1['sellSignal'].iloc[-2]==1:
                                                if trade['trigger_price']!=0:
                                                    if trade['comparator_type'] == '>=' and trade['direction_type']=='Dn Side' and trade['trigger_price']< self.prices[trade['symbol']]:
                                                        sig=True
                                                    if trade['comparator_type'] == '<=' and trade['direction_type']=='Dn Side' and  trade['trigger_price']> self.prices[trade['symbol']]:
                                                        sig=True
                                                    #print('cond4')
                                                else:
                                                    sig=True
                                                if sig:
                                                    if trade['BSmode']:
                                                        Signal=1
                                                        if trade['option_type']=='CE':
                                                            self.OBUY(trade,"CE",Signal)
                                                            
                                                        elif trade['option_type']=='PE':
                                                            Signal=1

                                                            self.OBUY(trade,"PE",Signal)
                                                        elif trade['option_type']=='FUT':
                                                            Signal=1
                                                            #self.FBUY(trade,"BUY",Signal)
                                                            self.FSELL(trade,"SELL",Signal)
                                                    else:
                                                        if trade['option_type']=='CE':
                                                            #print(trade)
                                                            Signal=1
                                                            self.OSELL(trade,"CE",Signal)
                                                            
                                                        elif trade['option_type']=='PE':
                                                            #print(trade)
                                                            Signal=1
                                                            self.OSELL(trade,"PE",Signal)
                                                        elif trade['option_type']=='FUT':
                                                            Signal=1
                                                            #self.FBUY(trade,"BUY",Signal)
                                                            self.FSELL(trade,"SELL",Signal)
                                    else:
                                        if trade['trigger_price']!=0 and 'None' in trade['method']:
                                            if trade['BSmode']:
                                                if trade['comparator_type'] == '>=' and trade['direction_type']=='Up Side':
                                                    Signal=1
                                                    #print('cond1')
                                                    if trade['option_type']=='CE' and trade['trigger_price']< self.prices[trade['symbol']]:
                                                        self.OBUY(trade,"CE",Signal)
                                                        
                                                    elif trade['option_type']=='PE' and trade['trigger_price']< self.prices[trade['symbol']]:
                                                        self.OBUY(trade,"PE",Signal)

                                                    elif trade['option_type']=='FUT'  and trade['trigger_price']< self.prices[trade['symbol']]:
                                                        print('con1')
                                                        self.FBUY(trade,"BUY",Signal)
                                        
                                                if trade['comparator_type'] == '>=' and trade['direction_type']=='Dn Side':
                                                    Signal=1
                                                    if trade['option_type']=='CE'  and trade['trigger_price']< self.prices[trade['symbol']]:
                                                        self.OBUY(trade,"CE",Signal)
                                                        
                                                    elif trade['option_type']=='PE' and  trade['trigger_price']< self.prices[trade['symbol']]:
                                                        Signal=1

                                                        self.OBUY(trade,"PE",Signal)
                                                    elif trade['option_type']=='FUT' and  trade['trigger_price']< self.prices[trade['symbol']]:
                                                        Signal=1
                                                        #self.FBUY(trade,"BUY",Signal)
                                                        self.FSELL(trade,"SELL",Signal)

                                                if trade['comparator_type'] == '<=' and trade['direction_type']=='Up Side':

                                                    if trade['option_type']=='CE' and  float(trade['trigger_price']) > self.prices[trade['symbol']]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OBUY(trade,"CE",Signal)
                                                    elif trade['option_type']=='PE' and  float(trade['trigger_price']) > self.prices[trade['symbol']]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OBUY(trade,"PE",Signal)
                                                    elif trade['option_type']=='FUT' and  float(trade['trigger_price']) > self.prices[trade['symbol']]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.FBUY(trade,"BUY",Signal)

                                                if trade['comparator_type'] == '<=' and trade['direction_type']=='Dn Side':
                                                    #print('thnwkkk')
                                                    #print(trade)
                                                    if trade['option_type']=='CE' and  trade['trigger_price']> self.prices[trade['symbol']]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OBUY(trade,"CE",Signal)
                                                        
                                                    elif trade['option_type']=='PE' and  trade['trigger_price']> self.prices[trade['symbol']]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OBUY(trade,"PE",Signal)

                                                    elif trade['option_type']=='FUT' and  trade['trigger_price']> self.prices[trade['symbol']]:
                                                        Signal=1
                                                        #self.FBUY(trade,"BUY",Signal)
                                                        self.FSELL(trade,"SELL",Signal)
                                            else:
                                                if trade['comparator_type'] == '>=' and trade['direction_type']=='Up Side':

                                                    #print('cond5')
                                                    if trade['option_type']=='CE' and  trade['trigger_price'] <self.prices[trade['symbol']]:
                                                        #print(trade)
                                                        Signal=-1
                                                        self.OSELL(trade,"CE",Signal)
                                                        
                                                    elif trade['option_type']=='PE' and  trade['trigger_price']< self.prices[trade['symbol']]:
                                                        #print(trade)
                                                        Signal=-1
                                                        self.OSELL(trade,"PE",Signal)
                                                    elif trade['option_type']=='FUT' and  trade['trigger_price']< self.prices[trade['symbol']]:
                                                        Signal=1
                                                        #self.FBUY(trade,"BUY",Signal)
                                                        self.FBUY(trade,"BUY",Signal)


                                                if trade['comparator_type'] == '>=' and trade['direction_type']=='Dn Side':

                                                    #print('cond6')
                                                    if trade['option_type']=='CE' and  trade['trigger_price']< self.prices[trade['symbol']]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OSELL(trade,"CE",Signal)
                                                        
                                                    elif trade['option_type']=='PE' and  trade['trigger_price']< self.prices[trade['symbol']]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OSELL(trade,"PE",Signal)
                                                    elif trade['option_type']=='FUT' and  trade['trigger_price']< self.prices[trade['symbol']]:
                                                        Signal=1
                                                        #self.FBUY(trade,"BUY",Signal)
                                                        self.FSELL(trade,"SELL",Signal)

                                                if trade['comparator_type'] == '<=' and trade['direction_type']=='Up Side':

                                                    #print('cond7')
                                                    if trade['option_type']=='CE' and  trade['trigger_price']> self.prices[trade['symbol']]:
                                                        #print(trade)
                                                        Signal=-1
                                                        self.OSELL(trade,"CE",Signal)
                                                        
                                                    elif trade['option_type']=='PE'  and  trade['trigger_price']> self.prices[trade['symbol']]:
                                                        #print(trade)
                                                        Signal=-1
                                                        self.OSELL(trade,"PE",Signal)
                                                    elif trade['option_type']=='FUT' and  trade['trigger_price']> self.prices[trade['symbol']]:
                                                        Signal=1
                                                        #self.FBUY(trade,"BUY",Signal)
                                                        self.FBUY(trade,"BUY",Signal)

                                                if trade['comparator_type'] == '<=' and trade['direction_type']=='Dn Side':

                                                    #print('cond8')
                                                    if trade['option_type']=='CE'  and  trade['trigger_price']> self.prices[trade['symbol']]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OSELL(trade,"CE",Signal)
                                                         
                                                    elif trade['option_type']=='PE' and  trade['trigger_price']> self.prices[trade['symbol']]:
                                                        #print(trade)
                                                        Signal=1
                                                        self.OSELL(trade,"PE",Signal)
                                                    elif trade['option_type']=='FUT' and  trade['trigger_price']> self.prices[trade['symbol']]:
                                                        Signal=1
                                                        #self.FBUY(trade,"BUY",Signal)
                                                        self.FSELL(trade,"SELL",Signal)
                                
                                    #self.strategy_collection.update_one({'botname': trade['botname']}, {'$set': {'position':'out'} })

                        #print('ggggggggggggggggggggggggggg')

                    
            except Exception as e:
                print(f"Error in WMAORDER: {e} ") 


    def FRACTALNUBIATIMEHEDGEORDER(self,trade):
        #signal-1 for buy -1 for sell
        if self.testmode or ((trade['user'] in self.userloggedin)):# and (datetime.date.today().weekday() < self.marketdays)):
            try:
                if trade:

                    if 'timetowait' not in list(trade.keys()):
                        trade['timetowait']=int(datetime.datetime.now().timestamp())
                    symbol=trade['symbol']
                    if symbol in ['BANKNIFTY','NIFTY','FINNIFTY','MIDCPNIFTY']:
                        symbol=symbol+'-I'
                    trades=list(self.opositions_collection.find({'botcode':trade['botcode'],'status':'open','user':trade['user']}))
                    if len(trades)>0:
                        if trade['position']=='out':
                            trade['position']='in'
                        #trade['position']='in'
                    #if len(trades)==0:
                    #print('thank then')
                    #print(self.dataframe1.keys())
                    #print(self.intradayganangle)
                    #print(self.dataframe2.keys())
                    df1=pd.DataFrame()
                    #print(self.rvt)
                    #print(self.shoonya.keys())
                    #print(self.prices.keys())
                    if True:#
                        if 'None' not in trade['method']:
                            if True:#trade['status']=='opened':
                                #print(self.dataframes['SILVERM'])
                                if 'On Spot' in trade['trigger_type']:
                                    symb=trade['symbol']
                                else:
                                    symb=symbol
                                #print('de;llllllll')
                                if  len(self.dataframes[symb]) >0:#.empty:

                                    tf='1m'
                                    tf=trade['timeframe']
                                    df=self.dataframes[symb].iloc[-self.candleswitch['15m']:]

                                    # Convert time to datetime
                                    #if trade['symbol'] in list(self.intradayganangle.keys()):
                                    #    print(self.intradayganangle[trade['symbol']])
                                        #return True
                                    df['date'] = pd.to_datetime(df['time'], format='%d-%m-%Y %H:%M:%S')  
                                    df['dates'] = df['date'].dt.date  
                                    #print("After creating 'dates' column - unique dates:", df['dates'].unique())  

                                    # Set index to date  
                                    df.set_index('date', inplace=True)  
                                    #print("After setting date index - index type:", df.index)  

                                    # Filter trading hours based on symbol  
                                    if trade['symbol'] in self.Mcxlist:  
                                        df = df.between_time('8:59', '23:55')  
                                    else:  
                                        df = df.between_time('9:14', '15:30')  
                                    # Resample for the current timeframe  
                                    gp = df.groupby('dates')  
                                    dfList = []  
                                    for k, res in gp:    
                                        resampledf = res.resample('{}T'.format(self.timeswitch[tf]), origin='start').agg({  
                                            'open': 'first',   
                                            'high': 'max',   
                                            'low': 'min',   
                                            'close': 'last',  
                                            'volume': 'sum'  
                                        })  
                                        resampledf.reset_index(inplace=True)  
                                        dfList.append(resampledf)
                                    #print(resampledf)  
                                    df1 = pd.concat(dfList, ignore_index=True)
                                    # Adjust last row based on time  
                                    lasttimedate = df1['date'].iloc[-1] + pd.to_timedelta(int(self.timeswitch[tf])-1, 'minutes')
                                    #print("Last original df 
                                    if tf !='1m':
                                        if lasttimedate != df.index[-1]:  
                                            df1 = df1.iloc[:-1] 
                                    #resampledf=dfList[-3]
                                    resampledf['day']=resampledf['date'].dt.date
                                    resampledf['time']=resampledf['date'].dt.time.apply(str)

                                    #print(resampledf5m)
                                    hline=0
                                    lline=0
                                    if (not resampledf.empty) and resampledf['day'].iloc[-1] == datetime.datetime.today().date():
                                        if "09:19:00" in list(resampledf['time']):
                                            #print(resampledf)
                                            firstclose=float(resampledf[resampledf['time']== "09:19:00"]['close'].iloc[-1])
                                            hline=firstclose*1.0009
                                            lline=firstclose*0.9991
                                            #print(hline,lline,firstclose)
                                    # Resample for 15-minute timeframe   
                                    # Resample for 15-minute timeframe  
                                    df5mList = []  
                                    for k, res in gp:    
                                        resampledf5m = res.resample('{}T'.format(self.timeswitch['5m']), origin='start').agg({  
                                            'open': 'first',   
                                            'high': 'max',   
                                            'low': 'min',   
                                            'close': 'last',  
                                            'volume': 'sum'  
                                        })  
                                        resampledf5m.reset_index(inplace=True)  
                                        df5mList.append(resampledf5m)
                                     
                                    df5m1 = pd.concat(df5mList, ignore_index=True)  
                                    
                                    # Adjust last row for 15-minute timeframe  
                                    lasttimedate = df5m1['date'].iloc[-1] + pd.to_timedelta(int(self.timeswitch['15m'])-1, 'minutes')
                                    if lasttimedate != df.index[-1]:  
                                        df5m1 = df5m1.iloc[:-1]

                                    df5m1['WMA']=TA.WMA(df5m1,period=5,column='close')
                                    df5m1['EMA']=TA.EMA(df5m1,period=5,column='open')
                                    df5m1['wcross']=np.where(df5m1['WMA']>df5m1['EMA'],1,np.where(df5m1['WMA']<df5m1['EMA'],-1,0))

                                    #gp = df.groupby('dates')  
                                    df15mList = []  
                                    for k, res in gp:    
                                        resampledf15m = res.resample('{}T'.format(self.timeswitch['15m']), origin='start').agg({  
                                            'open': 'first',   
                                            'high': 'max',   
                                            'low': 'min',   
                                            'close': 'last',  
                                            'volume': 'sum'  
                                        })  
                                        resampledf15m.reset_index(inplace=True)  
                                        df15mList.append(resampledf15m)  
                                    df15m1 = pd.concat(df15mList, ignore_index=True)  
                                    
                                    # Adjust last row for 15-minu te timeframe  
                                    lasttimedate = df15m1['date'].iloc[-1] + pd.to_timedelta(int(self.timeswitch['15m'])-1, 'minutes')
                                    if lasttimedate != df.index[-1]:  
                                        df15m1 = df15m1.iloc[:-1]

                                    df15m1['WMA']=TA.WMA(df15m1,period=5,column='close')
                                    df15m1['EMA']=TA.EMA(df15m1,period=5,column='open')
                                    df15m1['wcross']=np.where(df15m1['WMA']>df15m1['EMA'],1,np.where(df15m1['WMA']<df15m1['EMA'],-1,0))

                                    # Similar checkpoints can be added for the 75-minute timeframe processing  
                                    # Resample for 75-minute timeframe  
                                    #gp = df.groupby('dates')  
                                    df75mList = []  
                                    for k, res in gp:    
                                        resampledf75m = res.resample('{}T'.format(self.timeswitch['75m']), origin='start').agg({  
                                            'open': 'first',   
                                            'high': 'max',   
                                            'low': 'min',   
                                            'close': 'last',  
                                            'volume': 'sum'  
                                        })  
                                        resampledf75m.reset_index(inplace=True)  
                                        df75mList.append(resampledf75m)  
                                    df75m1 = pd.concat(df75mList, ignore_index=True) 
                                    # Reset df75m before checking last row  

                                    # Adjust last row for 75-minute timeframe  
                                    lasttimedate = df75m1['date'].iloc[-1] + pd.to_timedelta(int(self.timeswitch['75m'])-1, 'minutes')  
                                    if lasttimedate != df.index[-1]:  
                                        df75m1 = df75m1.iloc[:-1] 
                                    df75m1['WMA']=TA.WMA(df75m1,period=5,column='close')
                                    df75m1['EMA']=TA.EMA(df75m1,period=5,column='open')
                                    df75m1['wcross']=np.where(df75m1['WMA']>df75m1['EMA'],1,np.where(df75m1['WMA']<df75m1['EMA'],-1,0))


                                    df = df.reset_index()  

                                    #& (df1['wcross'].shift(1)!=1)
                                    #& (df1['wcross'].shift(1)!=-1)
                                    if 'WMA' == trade['method']:
                                        df1['buySignal'] = np.where((df5m1['wcross'].iloc[-1]==1)  & (df15m1['wcross'].iloc[-1]==1)& (df75m1['wcross'].iloc[-1]==1),0,1)
                                        df1['sellSignal'] =np.where((df5m1['wcross'].iloc[-1]==-1) & (df15m1['wcross'].iloc[-1]==-1)& (df75m1['wcross'].iloc[-1]==-1),0,1)
                                    
                                    #print(df1)
                                    Signal=0
                                    cvd_period = 21
                                    n = 2
                                    if 'Nubia' in trade['method']:

                                        df1=nubia_indicator(df1)
                                    if 'Cvd' in trade['method']:
                                        df1=calculate_cvd(df1,cvd_period) 
                                    df1=calculate_fractals(df1)
                                    df1=alphatrend_cal(df1)
                                    #print(df1[['date','close','fractaldir','out']].tail(5))
                                    df1['buySignal']=1
                                    df1['sellSignal']=1

                                    if 'Swap' == trade['method']:
                                        if trade['symbol'] in list(self.rvt.keys()):
                                            rvt=(self.rvt[trade['symbol']].iloc[0])
                                            if (not rvt['CE_Token'] in list(self.upstoxsymbols_tok.keys())) or (not rvt['CE_Token'] in list(self.upstoxsymbols_tok.keys())):

                                                self.add_token_to_websocket(rvt['CE_Token1'])
                                                self.add_token_to_websocket(rvt['PE_Token1'])
                                                #print(rvt)
                                                print(self.upstoxtok_symbols.keys())
                                                print(self.upstoxsymbols_tok[rvt['CE_Token']])

                                                print(self.upstoxsymbols_tok[rvt['PE_Token']])
                                            ce_symbol=self.upstoxsymbols_tok[rvt['CE_Token']]
                                            pe_symbol=self.upstoxsymbols_tok[rvt['PE_Token']]
                                            if (ce_symbol in list(self.dataframe2.keys()))  and (pe_symbol in list(self.dataframe2.keys())): 
                                                ce_df = self.dataframe2[ce_symbol]
                                                ce_df['time'] = pd.to_datetime(ce_df['time'])
                                                ce_df = ce_df.set_index('time')  # Reassign after setting index

                                                pe_df = self.dataframe2[pe_symbol]
                                                pe_df['time'] = pd.to_datetime(pe_df['time'])
                                                pe_df = pe_df.set_index('time')  # Reassign after setting index

                                                # Now resampling will work since 'time' is set as DatetimeIndex
                                                ce_df1 = ce_df.resample('5min', origin='start').agg({  
                                                    'open': 'first',   
                                                    'high': 'max',   
                                                    'low': 'min',   
                                                    'close': 'last',  
                                                    'volume': 'sum'  
                                                }) 

                                                pe_df1 = pe_df.resample('5min', origin='start').agg({  
                                                    'open': 'first',   
                                                    'high': 'max',   
                                                    'low': 'min',   
                                                    'close': 'last',  
                                                    'volume': 'sum'  
                                                })
                                                mdf=ce_df1
                                                mdf.columns=['ce_open','ce_high','ce_low','ce_close','ce_volume']
                                                mdf['pe_open']=pe_df1['open']  
                                                mdf['pe_high']=pe_df1['high']  
                                                mdf['pe_low']=pe_df1['low']  
                                                mdf['pe_close']=pe_df1['close']  
                                                mdf['pe_volume']=pe_df1['volume']  

                                                #ce_df.reset_index(inplace=True)  
                                                #print(self.dataframe1[ce_symbol])
                                                #print(self.dataframe2[ce_symbol])
                                                
                                                #ce_df1['Entry']=np.where((rvt['CE_Entry']<ce_df1['close'])&(rvt['PE_SL']<pe_df1['close']),0,1)

                                                #pe_df1['Entry']=np.where((rvt['PE_Entry']<pe_df1['close'])&(rvt['CE_SL']<ce_df1['close']),0,1)
                                                mdf['CE_Entry']=np.where((rvt['CE_Entry']<mdf['ce_close'])&(rvt['CE_Entry']>mdf['ce_open'])&(rvt['PE_SL']>mdf['pe_close']),0,1)
                                                mdf['PE_Entry']=np.where((rvt['PE_Entry']<mdf['pe_close'])&(rvt['PE_Entry']<mdf['pe_open'])&(rvt['CE_SL']>mdf['ce_close']),0,1)
                                                
                                                #print(mdf.head(5))
                                                #print(pe_df1.head(5))
                                                mdf['CE_CUBE_Entry']=np.where((rvt['CE_Entry']<mdf['ce_close'])&(rvt['CE_Entry']>mdf['ce_open'])&(rvt['PE_SL']>mdf['pe_close']),0,1)
                                                mdf['PE_CUBE_Entry']=np.where((rvt['PE_Entry']<mdf['pe_close'])&(rvt['PE_Entry']<mdf['pe_open'])&(rvt['CE_SL']>mdf['ce_close']),0,1)
                                                
                                                df1['buySignal'] = np.where((mdf['CE_Entry'].iloc[-1]),0,1)
                                                df1['sellSignal'] =np.where((mdf['PE_Entry'].iloc[-1]),0,1) 
                                                #df1['sellSignal']=0                                       
                                        
                                    if 'Ganangle' == trade['method']:
                                        if trade['symbol'] in list(self.intradayganangle.keys()):
                                            df1['gannbuyside']=self.intradayganangle[trade['symbol']]['Buy'].iloc[1]
                                            df1['gannsellside']=self.intradayganangle[trade['symbol']]['Sell'].iloc[1]

                                            df1['gannbuyslside']=self.intradayganangle[trade['symbol']]['Buy'].iloc[0]
                                            df1['gannsellslside']=self.intradayganangle[trade['symbol']]['Sell'].iloc[0]

                                            df1['buySignal'] = np.where((df1['gannbuyside']<df1['close']),0,1)
                                            df1['sellSignal'] =np.where((df1['gannsellside']>df1['close']) ,0,1)
                                    if 'Fractal' == trade['method']:
                                        df1['buySignal'] = np.where((df1['fractaldir']==1),0,1)
                                        df1['sellSignal'] =np.where((df1['fractaldir']==-1),0,1)
                                    elif 'HalfTrend' == trade['method']:
                                        trends=self.ASSALGO(df1,2,2)
                                        df1['trends']=trends
                                        df1['buySignal'] = np.where((df1['trends']==0)&(df1['trends'].shift(1)==1),0,1)
                                        df1['hfslbuysignal']=np.where((df1['trends']==0)&(df1['trends'].shift(1)==1),df1['low'],np.nan)
                                        df1['hfslbuysignal']=df1['hfslbuysignal'].ffill()
                                        df1['sellSignal'] =np.where((df1['trends']==1)&(df1['trends'].shift(1)==0),0,1)
                                        df1['hfslsellsignal']=np.where((df1['trends']==1)&(df1['trends'].shift(1)==0),df1['high'],np.nan)
                                        df1['hfslsellsignal']=df1['hfslsellsignal'].ffill()
                                        #print(df1[['date','trends','hfslbuysignal','hfslsellsignal']].tail(20))
                                    elif 'HalfTrendcont' == trade['method']:
                                        trends=self.ASSALGO(df1,2,2)
                                        df1['trends']=trends
                                        df1['buySignal'] = np.where((df1['trends']==0),0,1)
                                        df1['sellSignal'] =np.where((df1['trends']==1),0,1)
                                        #print('half')
                                        #print(df1['trends'])
                                    elif 'Alpha' == trade['method']:
                                        df1['buySignal'] = np.where((df1['out']==1)&(df1['out'].shift(1)==-1),0,1)
                                        df1['sellSignal'] =np.where((df1['out']==-1)&(df1['out'].shift(1)==1),0,1)
                                    elif 'Fractal & Nubia' == trade['method']:
                                        df1['buySignal'] = np.where((df1['fractaldir']==1)&(df1['ma1_trend']==0),0,1)
                                        df1['sellSignal'] =np.where((df1['fractaldir']==-1)&(df1['ma1_trend']==1),0,1)
                                    elif 'Fractal & Alpha' == trade['method']:
                                        df1['buySignal'] = np.where((df1['fractaldir']==1)&(df1['out']==1),0,1)
                                        df1['sellSignal'] =np.where((df1['fractaldir']==-1)&(df1['out']==-1),0,1)
                                    elif 'Fractal & Nubia & Laggingspan' == trade['method']:
                                        df1['buySignal'] = np.where((df1['fractaldir']==1)&(df1['ma1_trend']==0) &((df1['dirlagspan']=='up')),0,1)
                                        df1['sellSignal'] =np.where((df1['fractaldir']==-1)&(df1['ma1_trend']==1) &((df1['dirlagspan']=='dn')),0,1)
                                    elif 'Fractal & Nubia & (Laggingspan & Cvd)' == trade['method']:
                                        df1['buySignal'] = np.where((df1['fractaldir']==1)&(df1['ma1_trend']==0) &((df1['dirlagspan']=='up') &(df1['cvd']>0)),0,1)
                                        df1['sellSignal'] =np.where((df1['fractaldir']==-1)&(df1['ma1_trend']==1) &((df1['dirlagspan']=='dn')&(df1['cvd']<0)),0,1)
                                    elif 'Fractal & Nubia & (Laggingspan | Cvd)' == trade['method']:
                                        df1['buySignal'] = np.where((df1['fractaldir']==1)&(df1['ma1_trend']==0) &((df1['dirlagspan']=='up') |(df1['cvd']>0)),0,1)
                                        df1['sellSignal'] =np.where((df1['fractaldir']==-1)&(df1['ma1_trend']==1) &((df1['dirlagspan']=='dn')|(df1['cvd']<0)),0,1)


                        if trade['position']=='in':
                            #print(trade)
                            #print('zcross')
                            reason=''
                            #self.strategy_collection.update_one({'botcode': trade['botcode'],'user':trade['user']}, {'$set': {'position':'out'} })
                            Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                            positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                            if Intraday or positional or self.testmode:
                                Signal=False
                                if trade['slsignal']:
                                    reason='Signal Exit'
                                    if trade['direction_type']=='Up Side':
                                        if 'Swap' in trade['method']:
                                            if ce_symbol in list(self.prices.keys()):
                                                Signal=rvt['CE_TP1']<self.prices[ce_symbol]#(df1['fractaldir'].iloc[-1]==-1) 
                                        elif 'Ganangle' in trade['method']:
                                            if trade['symbol'] in list(self.intradayganangle.keys()):
                                                Signal=(self.intradayganangle[trade['symbol']]['Buy'].iloc[3]<float(self.prices[(str(trade['symbol']))])) or (df1['gannbuyslside'].iloc[-1]>df1['close'].iloc[-1])#df1['fractaldir'].iloc[-1]#(df1['fractaldir'].iloc[-1]==-1) 
                                        elif 'Fractal' in trade['method']:
                                            Signal=(df1['fractaldir'].iloc[-1]==-1) 
                                        elif 'Alpha' in trade['method']:
                                            Signal= (df1['out'].iloc[-1]==-1)
                                        elif 'WMA' in trade['method']:
                                            Signal= (df5m1['wcross'].iloc[-1]==-1)
                                        elif 'HalfTrend' == trade['method']:
                                            Signal= (df1['trends'].iloc[-1]==1) or (df1['hfslbuysignal'].iloc[-1]>float(self.prices[trade['symbol']]))
                                            #print((df1['trends'].iloc[-1]==1) , (df1['hfslbuysignal'].iloc[-1]>float(self.prices[trade['symbol']])))
                                    else:
                                        if 'Swap' in trade['method']:
                                            if pe_symbol in list(self.prices.keys()):
                                                Signal=rvt['PE_TP1']<self.prices[pe_symbol]
                                        if 'Ganangle' in trade['method']:
                                            if trade['symbol'] in list(self.intradayganangle.keys()):
                                                Signal=(self.intradayganangle[trade['symbol']]['Sell'].iloc[3]>float(self.prices[(str(trade['symbol']))])) or (df1['gannsellslside'].iloc[-1]<df1['close'].iloc[-1])
                                        elif 'Fractal' in trade['method']:
                                            Signal=(df1['fractaldir'].iloc[-1]==1) 
                                        elif 'Alpha' in trade['method']:
                                            Signal= (df1['out'].iloc[-1]==1)
                                        elif 'WMA' in trade['method']:
                                            Signal= (df5m1['wcross'].iloc[-1]==1)
                                        elif 'HalfTrend' == trade['method']:
                                            Signal= (df1['trends'].iloc[-1]==0) or(df1['hfslsellsignal'].iloc[-1]<float(self.prices[trade['symbol']]))
                                            #print((df1['trends'].iloc[-1]==0) ,(df1['hfslsellsignal'].iloc[-1]<float(self.prices[trade['symbol']])))

                                ztrade=(list(self.opositions_collection.find({'botcode':trade['botcode'],'status':'open'})))
                                if len(ztrade)==0:
                                    self.strategy_collection.update_one({'botcode': trade['botcode'],'user':trade['user']}, {'$set': {'position':'out'} })
                                for itrade in ztrade:
                                    pos=[]
                                    #tradec=(pd.DataFrame(itrade['pos']))
                                    pnl=0
                                    #print('112')
                                    tp1=False
                                    tp2=False
                                    sl=False
                                    for i in range(0,len(itrade['pos'])):

                                        de=(itrade['pos'][i])
                                        if de['type']!='FUT':
                                            if de['optionname'] not in list(self.prices.keys()):
                                                print('dogs1')
                                                try:
                                                    self.add_symbol_to_websocket(de['optionname'])
                                                except:
                                                    pass
                                                #print('gggg')
                                                if de['optionname'] not in list(self.prices.keys()):
                                                    #print('he')
                                                    print(self.api.get_quotes(itrade['exch'],de['optionname']))
                                                    self.prices[de['optionname']]=float(self.api.get_quotes(itrade['exch'],str(de['optiontoken']))['lp'])
                                                    print(de['optionname'])
                                                    print(self.prices)
                                            itrade['pos'][i]['optionexit']=self.prices[de['optionname']]
                                        else:
                                            if trade['symbol'] in self.Mcxlist:
                                                futureprices=float(self.prices[(str(trade['symbol']))])
                                            else:
                                                futureprices=float(self.prices[(str(trade['symbol']+'-I'))])
                                            
                                            itrade['pos'][i]['optionexit']=futureprices#float(self.prices[(str(trade['symbol']+'-I'))])
                                        itrade['pos'][i]['cpnl']=np.where(itrade['pos'][i]['side']=='BUY',float(float(itrade['pos'][i]['optionexit']-itrade['pos'][i]['optionentry'])*int(itrade['pos'][i]['optionlot'])*int(itrade['pos'][i]['lot'])),float(float(itrade['pos'][i]['optionentry']-itrade['pos'][i]['optionexit'])*int(itrade['pos'][i]['optionlot'])*int(itrade['pos'][i]['lot'])))
                                        itrade['pos'][i]['cpnl']=int(itrade['pos'][i]['cpnl'])
                                        pnl=pnl+itrade['pos'][i]['cpnl']
                                        itrade['pos'][i]['current_price']=self.prices[itrade['pos'][i]['symbol']]
                                        if 'spottp1' not in list(trade.keys()):
                                            trade['spottp1']=0
                                        if 'spottp2' not in list(trade.keys()):
                                            trade['spottp2']=0
                                        if 'spotsl' not in list(trade.keys()):
                                            trade['spotsl']=0
                                        #print(itrade['pos'][i])
                                        if trade['tptrigger_type'] == 'On Spot':
                                            if trade['direction_type'] == 'Up Side':
                                                tp1=itrade['pos'][i]['current_price']>=(itrade['pos'][i]['entry_price']+trade['tp1'])
                                                tp2=itrade['pos'][i]['current_price']>=(itrade['pos'][i]['entry_price']+trade['tp2'])
                                                sl=itrade['pos'][i]['current_price']<=(itrade['pos'][i]['entry_price']-trade['sl'])

                                                spottp1=itrade['pos'][i]['current_price']>=(trade['spottp1'])
                                                spottp2=itrade['pos'][i]['current_price']>=(trade['spottp2'])
                                                spotsl=itrade['pos'][i]['current_price']<=(trade['spotsl'])
                                            elif trade['direction_type'] == 'Dn Side':
                                                tp1=itrade['pos'][i]['current_price']<=(itrade['pos'][i]['entry_price']-trade['tp1'])
                                                tp2=itrade['pos'][i]['current_price']<=(itrade['pos'][i]['entry_price']-trade['tp2'])
                                                sl=itrade['pos'][i]['current_price']>=(itrade['pos'][i]['entry_price']+trade['sl'])

                                                spottp1=itrade['pos'][i]['current_price']<=(trade['spottp1'])
                                                spottp2=itrade['pos'][i]['current_price']<=(trade['spottp2'])
                                                spotsl=itrade['pos'][i]['current_price']>=(trade['spotsl'])

                                        elif trade['tptrigger_type'] == 'On Future':
                                            if 'futureprice' in itrade['pos'][i]:
                                                if trade['direction_type'] == 'Up Side':
                                                    tp1=itrade['pos'][i][itrade['pos'][i]['symbol']+'-I']>=(itrade['pos'][i]['entry_price']+trade['tp1'])
                                                    tp2=itrade['pos'][i][itrade['pos'][i]['symbol']+'-I']>=(itrade['pos'][i]['entry_price']+trade['tp2'])
                                                    sl=itrade['pos'][i][itrade['pos'][i]['symbol']+'-I']<=(itrade['pos'][i]['entry_price']-trade['sl'])
                                                    spottp1=itrade['pos'][i]['current_price']>=(trade['spottp1'])
                                                    spottp2=itrade['pos'][i]['current_price']>=(trade['spottp2'])
                                                    spotsl=itrade['pos'][i]['current_price']<=(trade['spotsl'])
                                                elif trade['direction_type'] == 'Dn Side':
                                                    tp1=itrade['pos'][i][itrade['pos'][i]['symbol']+'-I']<=(itrade['pos'][i]['entry_price']-trade['tp1'])
                                                    tp2=itrade['pos'][i][itrade['pos'][i]['symbol']+'-I']<=(itrade['pos'][i]['entry_price']-trade['tp2'])
                                                    sl=itrade['pos'][i][itrade['pos'][i]['symbol']+'-I']>=(itrade['pos'][i]['entry_price']+trade['sl'])
                                                    spottp1=itrade['pos'][i]['current_price']<=(trade['spottp1'])
                                                    spottp2=itrade['pos'][i]['current_price']<=(trade['spottp2'])
                                                    spotsl=itrade['pos'][i]['current_price']>=(trade['spotsl'])

                                        if trade['sltrigger_type'] == 'On Spot':
                                            if trade['direction_type'] == 'Up Side':
                                                sl=itrade['pos'][i]['current_price']<=(itrade['pos'][i]['entry_price']-trade['sl'])
                                            elif trade['direction_type'] == 'Dn Side':
                                                sl=itrade['pos'][i]['current_price']>=(itrade['pos'][i]['entry_price']+trade['sl'])
                                        elif trade['sltrigger_type'] == 'On Future':
                                            if 'futureprice' in itrade['pos'][i]:
                                                if trade['direction_type'] == 'Up Side':
                                                    sl=itrade['pos'][i][itrade['pos'][i]['symbol']+'-I']<=(itrade['pos'][i]['entry_price']-trade['sl'])
                                                elif trade['direction_type'] == 'Dn Side':
                                                    sl=itrade['pos'][i][itrade['pos'][i]['symbol']+'-I']>=(itrade['pos'][i]['entry_price']+trade['sl'])
                                        #print('113')
                                    #print('1131')
                                    rollover=datetime.datetime.strptime(itrade['pos'][i]['optionexpiry'], "%Y-%m-%d")-datetime.timedelta(days=int(trade['DaysHead']))

                                    itrade['pnl']=pnl
                                    #print('114')
                                    #print((pd.DataFrame([itrade]).to_dict('records')))
                                    userr=trade['user']
                                    #print('12')
                                    perlotpnl=pnl#int((pricesss-trade['optionentry'])*trade['optionlot'])
                                    
                                    #print(userr)
                                    if trade['trail']==1:
                                        if 'trail_stoploss' not in list(itrade.keys()):
                                            itrade['trail_stoploss']=0
                                        kti=trade['trail_stoploss']*2
                                        dti=int(perlotpnl/trade['trail_stoploss'])
                                        if perlotpnl>=kti and itrade['trail_stoploss']==0:
                                            itrade['trail_stoploss']=trade['trail_stoploss']
                                        elif perlotpnl>=kti and itrade['trail_stoploss'] !=0:
                                            fti=int(itrade['trail_stoploss']/trade['trail_stoploss'])
                                            #if fti >1:
                                            if (dti-fti) > 1:
                                                itrade['trail_stoploss']=itrade['trail_stoploss']+trade['trail_stoploss']
                                    else:
                                        itrade['trail_stoploss']=0
                                    if isinstance(rollover, datetime.datetime):
                                        rollover = rollover.date()
                                    else:
                                        rollover = rollover 
                                    if spotsl and trade['spotsl']!=0:
                                        pnl=float(itrade['pnl'])
                                        reason=f'Spot Stop Loss hit Exit pnl is {str(pnl)} '
                                        Signal=True
                                    if spottp1 and trade['spottp1']!=0:
                                        pnl=float(itrade['pnl'])
                                        reason=f'Spot TP1 hit Exit pnl is {str(pnl)} '
                                        Signal=True
                                    if spottp2 and trade['spottp2']!=0:
                                        pnl=float(itrade['pnl'])
                                        reason=f'Spot TP2 Loss hit Exit pnl is {str(pnl)} '
                                        Signal=True
                                    if  (itrade['pnl'] <= (itrade['trail_stoploss'])) and itrade['trail_stoploss']!=0 and trade['trail']==1:
                                        pnl=float(itrade['pnl'])
                                        reason=reason+f'Trail Stop Loss hit Exit pnl is {str(pnl)} '
                                        Signal=True
                                    if datetime.datetime.now().time()>datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time() and trade['Intraday']:
                                        pnl=float(itrade['pnl'])
                                        reason=reason+f'Intraday hit Exit pnl is {str(pnl)} '
                                        Signal=True
                                    if datetime.datetime.now().time()>datetime.datetime.strptime(trade['RolloverTime'], '%H:%M').time() and ( ((datetime.date.today())>=rollover)):
                                        pnl=float(itrade['pnl'])
                                        reason=reason+f'Rollover time hit Exit pnl is {str(pnl)} '
                                        Signal=True
                                    if sl:
                                        pnl=float(itrade['pnl'])
                                        reason=f'Stop Loss hit Exit pnl is {str(pnl)} '
                                        Signal=True
                                    if tp1:
                                        pnl=float(itrade['pnl'])
                                        reason=f'Take Profit hit Exit pnl is {str(pnl)} '
                                        Signal=True
                                    if 'pnl' in list(trade.keys()) and float(itrade['pnl'])>float(trade['pnl']):
                                        pnl=float(itrade['pnl'])
                                        reason=f'Profit Exit pnl is {str(pnl)} '
                                        Signal=True
                                    if Signal or (trade['status'] in ['paused','closed']) :#or (itrade['decision']=='exitit'):
                                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### USER EXIT HIT ### {reason}')
                                        #trade['lot']=0
                                        itrade['reason']=f'{str(datetime.datetime.now())} :: {userr} :: ### USER EXIT HIT ### {reason}'
                                        
                                        itrade['status']='close'
                                        trade['position']='out'

                                        for trad in itrade['pos'][::-1]:

                                            if trad['live']:
                                                lot=trad['lot']
                                                #place_trade('NFO',trade['EntryOption'], trade['Lot'], 'sell')
                                                z=self.broker_collection.find_one({'user':trade['user']})
                                                if z['selectedbroker']=='shoonya':
                                                    dire='S'
                                                    if 'SELL' in trad['side']:
                                                        dire='B'
                                                    ret = self.shoonya[trad['user']].place_order(buy_or_sell=dire, product_type='M',
                                                        exchange=trad['exch'], tradingsymbol=trad['optionname'], 
                                                        quantity=int(trad['optionlot'])*int(trad['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                                        retention='DAY', remarks='my_order_001')
                                                elif z['selectedbroker']=='aliceblue':
                                                    dire=TransactionType.Sell 
                                                    if 'SELL' in trad['side']:
                                                        dire=TransactionType.Buy 

                                                    instrument=self.alice[trade['user']].get_instrument_by_symbol(trad['exch'], trad['optionname'])
                                                    ret=self.alice[trade['user']].place_order(transaction_type =dire,
                                                                 instrument = instrument,
                                                                 quantity =int(trad['optionlot'])*int(trad['lot']),
                                                                 order_type = OrderType.Market,
                                                                 product_type =ProductType.Delivery,
                                                                 price = 0.0,
                                                                 trigger_price = None,
                                                                 stop_loss = None,
                                                                 square_off = None,
                                                                 trailing_sl = None,
                                                                 is_amo = False,
                                                                 order_tag='order1')    
                                        trade['timetowait']=int(datetime.datetime.now().timestamp())+int((int(self.timeswitch[trade['timeframe']])*60))
                                        print('13')

                                        itrade['exittime']=int(datetime.datetime.now().timestamp())
                                        
                                        
                                        #del itrade['_id']
                                        if 'usetype' in list(trade.keys()) and trade['usetype']==True and trade['status']!='paused':
                                            trade['status']='opened'
                                        else:
                                            trade['status']='paused'
                                        self.strategy_collection.update_one({'botcode': trade['botcode']}, {'$set': trade })

                                    self.opositions_collection.update_one({'_id':itrade['_id']}, {'$set': itrade })
                                        
                                    #print(itrade)
                                    
 


                        if  trade['position']=='out' and trade['status']=='opened' and (datetime.datetime.now().time()>datetime.datetime.strptime(trade['afterentrytime'], '%H:%M').time()) and trade['timetowait'] <= int(datetime.datetime.now().timestamp()):
                                #print('ifddddddddddddddd')
                                #self.strategy_collection.update_one({'botcode': trade['botcode'],'user':trade['user']}, {'$set': {'position':'out'} })
                                Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                                positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                                if Intraday or positional or self.testmode:
                                    Signal=False
                                    sig=False
                                    if 'None' not in trade['method']:
                                        if trade['direction_type']=='Up Side':
                                            if df1['buySignal'].iloc[-1]==0:# and df1['buySignal'].iloc[-2]==1 :
                                                if trade['trigger_price']!=0:
                                                    if trade['comparator_type'] == '>=' and trade['direction_type']=='Up Side' and trade['trigger_price']> self.prices[trade['symbol']]:
                                                        sig=True
                                                    elif trade['comparator_type'] == '<=' and trade['direction_type']=='Up Side' and  trade['trigger_price'] < self.prices[trade['symbol']]:
                                                        sig=True
                                                else:
                                                    sig=True
                                                if sig:
                                                    Signal=True
                                        else:
                                            if df1['sellSignal'].iloc[-1]==0:# and df1['sellSignal'].iloc[-2]==1:
                                                if trade['trigger_price']!=0:
                                                    if trade['comparator_type'] == '>=' and trade['direction_type']=='Dn Side' and trade['trigger_price']< self.prices[trade['symbol']]:
                                                        sig=True
                                                    if trade['comparator_type'] == '<=' and trade['direction_type']=='Dn Side' and  trade['trigger_price']> self.prices[trade['symbol']]:
                                                        sig=True
                                                    #print('cond4')
                                                else:
                                                    sig=True
                                                if sig:
                                                    Signal=True
                                    else:
                                        if trade['trigger_price']!=0 and 'None' in trade['method']:
                                            if trade['comparator_type'] == '>=' and trade['direction_type']=='Up Side' and trade['trigger_price']< self.prices[trade['symbol']]:
                                                Signal=True
                                    
                                            if trade['comparator_type'] == '>=' and trade['direction_type']=='Dn Side' and trade['trigger_price']< self.prices[trade['symbol']]:
                                                Signal=True
                                            if trade['comparator_type'] == '<=' and trade['direction_type']=='Up Side' and trade['trigger_price']> self.prices[trade['symbol']]:
                                                Signal=True
                                            if trade['comparator_type'] == '<=' and trade['direction_type']=='Dn Side' and trade['trigger_price']> self.prices[trade['symbol']]:
                                                Signal=True
                                    if Signal:
                                        poss=[]
                                        ztrade=pd.DataFrame(trade['legs'])
                                        ztrade=ztrade.sort_values(by='side')

                                        
                                        exch = 'NFO' if trade['symbol'] not in self.Mcxlist else 'MCX'
                                        for trad in ztrade.to_dict('records'):
                                            if trade['method']!='Swap':
                                                if 'FUT' in trad['option']:
                                                    #print("Futures option detected")
                                                    option, optionlot, optionexpiry, optiontoken = self.MainFutureSelect(trade['symbol'], trad['expiry'])
                                                    print(f"MainFutureSelect returned: option={option}, lot={optionlot}, expiry={optionexpiry}, token={optiontoken}")
                                                    rollover1 = datetime.datetime.strptime(f"{optionexpiry} {trade['RolloverTime']}", "%Y-%m-%d %H:%M")
                                                    if (datetime.datetime.now() + datetime.timedelta(days=trade['DaysHead'])) >= rollover1:
                                                        trad['expiry'] = 'Next Month' if 'Current Month' in trad['expiry'] else trad['expiry']
                                                        option, optionlot, optionexpiry, optiontoken = self.MainFutureSelect(trade['symbol'], trad['expiry'])
                                                        print(f"MainFutureSelect updated returned: option={option}, lot={optionlot}, expiry={optionexpiry}, token={optiontoken}")

                                                    #print(f"Final Futures details: option={option}, lot={optionlot}, expiry={optionexpiry}, token={optiontoken}")
                                                else:
                                                    option, optionlot, optionexpiry, optiontoken = self.MainOptionSelect( trade['symbol'], trad['option'], int(trad['strike']), trad['expiry']                              )
                                                    print(f"MainOptionSelect returned: option={option}, lot={optionlot}, expiry={optionexpiry}, token={optiontoken}")
                                                    rollover1 = datetime.datetime.strptime(f"{optionexpiry} {trade['RolloverTime']}", "%Y-%m-%d %H:%M")
                                                    if (datetime.datetime.now() + datetime.timedelta(days=trade['DaysHead'])) >= rollover1:
                                                        trad['expiry'] = 'Next Week' if 'Current Week' in trad['expiry'] else 'Next Month' if 'Current Month' in trad['expiry'] else trad['expiry']
                                                        option, optionlot, optionexpiry, optiontoken = self.MainOptionSelect(  trade['symbol'], trad['option'], int(trad['strike']), trad['expiry'])
                                            else:
                                                if df1['buySignal'].iloc[-1]==0 and trade['direction_type']=='Up Side':
                                                    tradesymbol=ce_symbol
                                                elif df1['sellSignal'].iloc[-1]==0 and trade['direction_type']!='Up Side':
                                                    tradesymbol=pe_symbol
                                                option, optionlot, optionexpiry, optiontoken = self.MainDirectOptionSelect( tradesymbol)
                                                print(f"MainOptionSelect returned: option={option}, lot={optionlot}, expiry={optionexpiry}, token={optiontoken}")

                                        for trad in ztrade.to_dict('records'):
                                            if trade['method']!='Swap':
                                                if 'FUT' in trad['option']:
                                                    #print("Futures option detected")
                                                    option, optionlot, optionexpiry, optiontoken = self.MainFutureSelect(trade['symbol'], trad['expiry'])
                                                    print(f"MainFutureSelect returned: option={option}, lot={optionlot}, expiry={optionexpiry}, token={optiontoken}")
                                                    rollover1 = datetime.datetime.strptime(f"{optionexpiry} {trade['RolloverTime']}", "%Y-%m-%d %H:%M")
                                                    if (datetime.datetime.now() + datetime.timedelta(days=trade['DaysHead'])) >= rollover1:
                                                        trad['expiry'] = 'Next Month' if 'Current Month' in trad['expiry'] else trad['expiry']
                                                        option, optionlot, optionexpiry, optiontoken = self.MainFutureSelect(trade['symbol'], trad['expiry'])
                                                        print(f"MainFutureSelect updated returned: option={option}, lot={optionlot}, expiry={optionexpiry}, token={optiontoken}")

                                                    #print(f"Final Futures details: option={option}, lot={optionlot}, expiry={optionexpiry}, token={optiontoken}")
                                                else:
                                                    option, optionlot, optionexpiry, optiontoken = self.MainOptionSelect( trade['symbol'], trad['option'], int(trad['strike']), trad['expiry']                              )
                                                    print(f"MainOptionSelect returned: option={option}, lot={optionlot}, expiry={optionexpiry}, token={optiontoken}")
                                                    rollover1 = datetime.datetime.strptime(f"{optionexpiry} {trade['RolloverTime']}", "%Y-%m-%d %H:%M")
                                                    if (datetime.datetime.now() + datetime.timedelta(days=trade['DaysHead'])) >= rollover1:
                                                        trad['expiry'] = 'Next Week' if 'Current Week' in trad['expiry'] else 'Next Month' if 'Current Month' in trad['expiry'] else trad['expiry']
                                                        option, optionlot, optionexpiry, optiontoken = self.MainOptionSelect(  trade['symbol'], trad['option'], int(trad['strike']), trad['expiry'])
                                                
                                            else:
                                                if df1['buySignal'].iloc[-1]==0 and trade['direction_type']=='Up Side':
                                                    tradesymbol=ce_symbol
                                                elif df1['sellSignal'].iloc[-1]==0 and trade['direction_type']!='Up Side':
                                                    tradesymbol=pe_symbol
                                                option, optionlot, optionexpiry, optiontoken = self.MainDirectOptionSelect( tradesymbol)
                                                print(f"MainOptionSelect returned: option={option}, lot={optionlot}, expiry={optionexpiry}, token={optiontoken}")

                                            if trade['live']:
                                                lot=optionlot
                                                #place_trade('NFO',trade['EntryOption'], trade['Lot'], 'sell')
                                                z=self.broker_collection.find_one({'user':trade['user']})
                                                if z['selectedbroker']=='shoonya':
                                                    dire='B'
                                                    if 'SELL' in trad['side']:
                                                        dire='S'
                                                    ret = self.shoonya[trade['user']].place_order(buy_or_sell=dire, product_type='M',
                                                        exchange=exch, tradingsymbol=option, 
                                                        quantity=int(optionlot)*int(trad['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                                        retention='DAY', remarks='my_order_001')
                                                elif z['selectedbroker']=='aliceblue':
                                                    dire=TransactionType.Buy 
                                                    if 'SELL' in trad['side']:
                                                        dire=TransactionType.Sell 

                                                    instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, option)
                                                    ret=self.alice[trade['user']].place_order(transaction_type =dire,
                                                                 instrument = instrument,
                                                                 quantity = int(optionlot)*int(trad['lot']),
                                                                 order_type = OrderType.Market,
                                                                 product_type =ProductType.Delivery,
                                                                 price = 0.0,
                                                                 trigger_price = None,
                                                                 stop_loss = None,
                                                                 square_off = None,
                                                                 trailing_sl = None,
                                                                 is_amo = False,
                                                                 order_tag='order1')

                                                    print(ret)
                                                #print(self.prices)
                                                option1=option
                                                print('uuuuuuuuuuuuuuuu')
                                                if trade['symbol'] in self.Mcxlist:
                                                    futureprices=float(self.prices[(str(trade['symbol']))])
                                                else:
                                                    futureprices=float(self.prices[(str(trade['symbol']+'-I'))])
                                                
                                                if 'FUT' in trad['option'] and trade['symbol'] not in self.Mcxlist:
                                                    option=(str(trade['symbol']+'-I'))
                                                elif 'FUT' in trad['option'] and trade['symbol'] in self.Mcxlist:
                                                    option=(str(trade['symbol']))
                                                print('hellll')
                                                pos={'user':str(trade['user']),'botname':trade['botname'],'time':int(datetime.datetime.now().timestamp()),'symbol':trade['symbol'],'entry_price':float(self.prices[trade['symbol']])
                                                ,'side':trad['side'],'status':"open",'pnl':0,'lot':trad['lot'],'type':trad['option'],
                                                'optionentry':float(self.prices[option]),'optionexit':float(self.prices[option]),'optionlot':int(optionlot),'optionexpiry':str(optionexpiry),
                                                'optionname':str(option1), 'pnlhalf':0,"decision":"intrade",'live':trade['live'],
                                                'exch':exch,'current_price':float(self.prices[trade['symbol']]),'botcode':trade['botcode'],'optiontoken':int(optiontoken),'trail_stoploss':0,'futureprice':futureprices}

                                                poss.append(pos)
                                                print(pos)

                                        pos1={'user':str(trade['user']),'botname':trade['botname'],'time':int(datetime.datetime.now().timestamp()),'symbol':trade['symbol'],'status':"open",'live':trade['live'],
                                                'exch':exch,'botcode':trade['botcode'],'pos':poss}

                                        self.opositions_collection.insert_one(pos1)
                                        self.strategy_collection.update_one({'botcode': trade['botcode']}, {'$set': {'position': 'in'}})
            except Exception as e:
                print(f"Error in FRACTALNUBIATIMEHEDGEORDER: {e} ") 



    def FRACTALNUBIATIMEHEDGEOPTIONORDER(self,trade):
        #signal-1 for buy -1 for sell
        #print('helllo')
        if self.testmode or ((trade['user'] in self.userloggedin)):# and (datetime.date.today().weekday() < self.marketdays)):
            try:
                #print('hrel;lklk')
                if trade:

                    if 'timetowait' not in list(trade.keys()):
                        trade['timetowait']=int(datetime.datetime.now().timestamp())
                    symbol=trade['symbol']
                    if symbol in ['BANKNIFTY','NIFTY','FINNIFTY','MIDCPNIFTY']:
                        symbol=symbol+'-I'
                    trades=list(self.opositions_collection.find({'botcode':trade['botcode'],'status':'open','user':trade['user']}))
                    if len(trades)>0:
                        if trade['position']=='out':
                            trade['position']='in'
                        #trade['position']='in'
                    #if len(trades)==0:
                    #print(' thank uy')
                    df1=pd.DataFrame()
                    #print(self.shoonya.keys())
                    #print(self.prices.keys())
                    if True:#
                        if 'None' not in trade['method']:
                            if True:#trade['status']=='opened':
                                #print(self.dataframes['SILVERM'])
                                if 'On Spot' in trade['trigger_type']:
                                    symb=trade['symbol']
                                else:
                                    symb=symbol
                                #print('de;llllllll')
                                if  len(self.dataframes[symb]) >0:#.empty:

                                    tf='1m'
                                    tf=trade['timeframe']
                                    df=self.dataframes[symb].iloc[-self.candleswitch['15m']:]

                                    # Convert time to datetime  
                                    df['date'] = pd.to_datetime(df['time'], format='%d-%m-%Y %H:%M:%S')  
                                    df['dates'] = df['date'].dt.date  
                                    #print("After creating 'dates' column - unique dates:", df['dates'].unique())  

                                    # Set index to date  
                                    df.set_index('date', inplace=True)  
                                    #print("After setting date index - index type:", df.index)  

                                    # Filter trading hours based on symbol  
                                    if trade['symbol'] in self.Mcxlist:  
                                        df = df.between_time('8:59', '23:55')  
                                    else:  
                                        df = df.between_time('9:14', '15:30')  
                                    # Resample for the current timeframe  
                                    gp = df.groupby('dates')  
                                    dfList = []

                                    for k, res in gp:    
                                        resampledf = res.resample('{}T'.format(self.timeswitch[tf]), origin='start').agg({  
                                            'open': 'first',   
                                            'high': 'max',   
                                            'low': 'min',   
                                            'close': 'last',  
                                            'volume': 'sum'  
                                        })  
                                        resampledf.reset_index(inplace=True)  
                                        dfList.append(resampledf)
                                    #print(resampledf.head(9))
                                    df1 = pd.concat(dfList, ignore_index=True)
                                    # Adjust last row based on time  
                                    lasttimedate = df1['date'].iloc[-1] + pd.to_timedelta(int(self.timeswitch[tf])-1, 'minutes')
                                    #print("Last original df 
                                    if tf !='1m':
                                        if lasttimedate != df.index[-1]:  
                                            df1 = df1.iloc[:-1]  
                                    #resampledf=dfList[-3]
                                    resampledf['day']=resampledf['date'].dt.date
                                    resampledf['time']=resampledf['date'].dt.time.apply(str)

                                    #print(resampledf5m)
                                    hline=0
                                    lline=0
                                    if (not resampledf.empty) and resampledf['day'].iloc[-1] == datetime.datetime.today().date():
                                        if "09:19:00" in list(resampledf['time']):
                                            #print(resampledf)
                                            firstclose=float(resampledf[resampledf['time']== "09:19:00"]['close'].iloc[-1])
                                            hline=firstclose*1.0009
                                            lline=firstclose*0.9991
                                            #print(hline,lline,firstclose)
                                    # Resample for 15-minute timeframe  
                                    df5mList = []  
                                    for k, res in gp:    
                                        resampledf5m = res.resample('{}T'.format(self.timeswitch['5m']), origin='start').agg({  
                                            'open': 'first',   
                                            'high': 'max',   
                                            'low': 'min',   
                                            'close': 'last',  
                                            'volume': 'sum'  
                                        })  
                                        resampledf5m.reset_index(inplace=True)  
                                        df5mList.append(resampledf5m)

                                    df5m1 = pd.concat(df5mList, ignore_index=True)  
                                    
                                    # Adjust last row for 15-minute timeframe  
                                    lasttimedate = df5m1['date'].iloc[-1] + pd.to_timedelta(int(self.timeswitch['15m'])-1, 'minutes')
                                    if lasttimedate != df.index[-1]:  
                                        df5m1 = df5m1.iloc[:-1]

                                    df5m1['WMA']=TA.WMA(df5m1,period=5,column='close')
                                    df5m1['EMA']=TA.EMA(df5m1,period=5,column='open')
                                    df5m1['wcross']=np.where(df5m1['WMA']>df5m1['EMA'],1,np.where(df5m1['WMA']<df5m1['EMA'],-1,0))

                                    #gp = df.groupby('dates')  
                                    df15mList = []  
                                    for k, res in gp:    
                                        resampledf15m = res.resample('{}T'.format(self.timeswitch['15m']), origin='start').agg({  
                                            'open': 'first',   
                                            'high': 'max',   
                                            'low': 'min',   
                                            'close': 'last',  
                                            'volume': 'sum'  
                                        })  
                                        resampledf15m.reset_index(inplace=True)  
                                        df15mList.append(resampledf15m)  
                                    df15m1 = pd.concat(df15mList, ignore_index=True)  
                                    
                                    # Adjust last row for 15-minute timeframe  
                                    lasttimedate = df15m1['date'].iloc[-1] + pd.to_timedelta(int(self.timeswitch['15m'])-1, 'minutes')
                                    if lasttimedate != df.index[-1]:  
                                        df15m1 = df15m1.iloc[:-1]

                                    df15m1['WMA']=TA.WMA(df15m1,period=5,column='close')
                                    df15m1['EMA']=TA.EMA(df15m1,period=5,column='open')
                                    df15m1['wcross']=np.where(df15m1['WMA']>df15m1['EMA'],1,np.where(df15m1['WMA']<df15m1['EMA'],-1,0))

                                    # Similar checkpoints can be added for the 75-minute timeframe processing  
                                    # Resample for 75-minute timeframe  
                                    #gp = df.groupby('dates')  
                                    df75mList = []  
                                    for k, res in gp:    
                                        resampledf75m = res.resample('{}T'.format(self.timeswitch['75m']), origin='start').agg({  
                                            'open': 'first',   
                                            'high': 'max',   
                                            'low': 'min',   
                                            'close': 'last',  
                                            'volume': 'sum'  
                                        })  
                                        resampledf75m.reset_index(inplace=True)  
                                        df75mList.append(resampledf75m)  
                                    df75m1 = pd.concat(df75mList, ignore_index=True) 
                                    # Reset df75m before checking last row  

                                    # Adjust last row for 75-minute timeframe  
                                    lasttimedate = df75m1['date'].iloc[-1] + pd.to_timedelta(int(self.timeswitch['75m'])-1, 'minutes')  
                                    if lasttimedate != df.index[-1]:  
                                        df75m1 = df75m1.iloc[:-1] 
                                    df75m1['WMA']=TA.WMA(df75m1,period=5,column='close')
                                    df75m1['EMA']=TA.EMA(df75m1,period=5,column='open')
                                    df75m1['wcross']=np.where(df75m1['WMA']>df75m1['EMA'],1,np.where(df75m1['WMA']<df75m1['EMA'],-1,0))


                                    df = df.reset_index()  

                                    if 'WMA' == trade['method']:
                                        df1['buySignal'] = np.where((df5m1['wcross'].iloc[-1]==1)  & (df15m1['wcross'].iloc[-1]==1)& (df75m1['wcross'].iloc[-1]==1),0,1)
                                        df1['sellSignal'] =np.where((df5m1['wcross'].iloc[-1]==-1) & (df15m1['wcross'].iloc[-1]==-1)& (df75m1['wcross'].iloc[-1]==-1),0,1)
                                    
                                    #print(df1)
                                    Signal=0
                                    cvd_period = 21
                                    n = 2
                                    if 'Nubia' in trade['method']:

                                        df1=nubia_indicator(df1)
                                    if 'Cvd' in trade['method']:
                                        df1=calculate_cvd(df1,cvd_period) 
                                    df1=calculate_fractals(df1)
                                    df1=alphatrend_cal(df1)
                                    if trade['method']=='firstintradayclose':
                                        if hline!=0:
                                            df1['buySignal'] = np.where((df1['close'].shift(3)<hline)&(df1['close'].shift(2)>hline)&(df1['high'].shift(1)>df1['high'].shift(2)),0,1)
                                            df1['sellSignal'] =np.where((df1['close'].shift(3)>lline)&(df1['close'].shift(2)<lline)&(df1['low'].shift(1)<df1['low'].shift(2)),0,1)
                                    if 'Fractal' == trade['method']:
                                        df1['buySignal'] = np.where((df1['fractaldir']==1),0,1)
                                        df1['sellSignal'] =np.where((df1['fractaldir']==-1),0,1)
                                    if 'HalfTrend' == trade['method']:
                                        trends=self.ASSALGO(df1,2,2)
                                        df1['trends']=trends
                                        df1['buySignal'] = np.where((df1['trends']==0)&(df1['trends'].shift(1)==1),0,1)
                                        df1['hfslbuysignal']=np.where((df1['trends']==0)&(df1['trends'].shift(1)==1),df1['low'],np.nan)
                                        df1['hfslbuysignal']=df1['hfslbuysignal'].ffill()
                                        df1['sellSignal'] =np.where((df1['trends']==1)&(df1['trends'].shift(1)==0),0,1)
                                        df1['hfslsellsignal']=np.where((df1['trends']==1)&(df1['trends'].shift(1)==0),df1['high'],np.nan)
                                        df1['hfslsellsignal']=df1['hfslsellsignal'].ffill()
                                    if 'HalfTrendcont' == trade['method']:
                                        trends=self.ASSALGO(df1,2,2)
                                        df1['trends']=trends
                                        df1['buySignal'] = np.where((df1['trends']==0),0,1)
                                        df1['sellSignal'] =np.where((df1['trends']==1),0,1)
                                    if 'Alpha' == trade['method']:
                                        df1['buySignal'] = np.where((df1['out']==1)&(df1['out'].shift(1)==-1),0,1)
                                        df1['sellSignal'] =np.where((df1['out']==-1)&(df1['out'].shift(1)==1),0,1)
                                    elif 'Fractal & Nubia' == trade['method']:
                                        df1['buySignal'] = np.where((df1['fractaldir']==1)&(df1['ma1_trend']==0),0,1)
                                        df1['sellSignal'] =np.where((df1['fractaldir']==-1)&(df1['ma1_trend']==1),0,1)
                                    elif 'Fractal & Alpha' == trade['method']:
                                        df1['buySignal'] = np.where((df1['fractaldir']==1)&(df1['out']==1),0,1)
                                        df1['sellSignal'] =np.where((df1['fractaldir']==-1)&(df1['out']==-1),0,1)
                                    elif 'Fractal & Nubia & Laggingspan' == trade['method']:
                                        df1['buySignal'] = np.where((df1['fractaldir']==1)&(df1['ma1_trend']==0) &((df1['dirlagspan']=='up')),0,1)
                                        df1['sellSignal'] =np.where((df1['fractaldir']==-1)&(df1['ma1_trend']==1) &((df1['dirlagspan']=='dn')),0,1)
                                    elif 'Fractal & Nubia & (Laggingspan & Cvd)' == trade['method']:
                                        df1['buySignal'] = np.where((df1['fractaldir']==1)&(df1['ma1_trend']==0) &((df1['dirlagspan']=='up') &(df1['cvd']>0)),0,1)
                                        df1['sellSignal'] =np.where((df1['fractaldir']==-1)&(df1['ma1_trend']==1) &((df1['dirlagspan']=='dn')&(df1['cvd']<0)),0,1)
                                    elif 'Fractal & Nubia & (Laggingspan | Cvd)' == trade['method']:
                                        df1['buySignal'] = np.where((df1['fractaldir']==1)&(df1['ma1_trend']==0) &((df1['dirlagspan']=='up') |(df1['cvd']>0)),0,1)
                                        df1['sellSignal'] =np.where((df1['fractaldir']==-1)&(df1['ma1_trend']==1) &((df1['dirlagspan']=='dn')|(df1['cvd']<0)),0,1)


                        if trade['position']=='in':
                            Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                            positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                            if Intraday or positional or self.testmode:
                                Signal=False
                                if trade['slsignal']:
                                    if trade['direction_type']=='Up Side':
                                        if 'Fractal' in trade['method']:
                                            Signal=(df1['fractaldir'].iloc[-1]==-1) 
                                        elif 'Alpha' in trade['method']:
                                            Signal= (df1['out'].iloc[-1]==-1)
                                        elif 'WMA' in trade['method']:
                                            Signal= (df5m1['wcross'].iloc[-1]==-1)
                                        elif 'HalfTrend' == trade['method']:
                                            Signal= (df1['trends'].iloc[-1]==1) or (df1['hfslbuysignal'].iloc[-1]>float(self.prices[trade['symbol']]))


                                    else:
                                        if 'Fractal' in trade['method']:
                                            Signal=(df1['fractaldir'].iloc[-1]==1) 
                                        elif 'Alpha' in trade['method']:
                                            Signal= (df1['out'].iloc[-1]==1)
                                        elif 'WMA' in trade['method']:
                                            Signal= (df5m1['wcross'].iloc[-1]==1)
                                        elif 'HalfTrend' == trade['method']:
                                            Signal= (df1['trends'].iloc[-1]==0) or(df1['hfslsellsignal'].iloc[-1]<float(self.prices[trade['symbol']]))


                                ztrade=(list(self.opositions_collection.find({'botcode':trade['botcode'],'status':'open'})))
                                if len(ztrade)==0:
                                    self.strategy_collection.update_one({'botcode': trade['botcode'],'user':trade['user']}, {'$set': {'position':'out'} })
                                for itrade in ztrade:
                                    pos=[]
                                    #tradec=(pd.DataFrame(itrade['pos']))
                                    pnl=0
                                    #print('112')
                                    tp1=False
                                    tp2=False
                                    sl=False
                                    for i in range(0,len(itrade['pos'])):

                                        de=(itrade['pos'][i])
                                        if de['type']!='FUT':
                                            if de['optionname'] not in list(self.prices.keys()):
                                                print('dogs1')
                                                try:
                                                    self.add_symbol_to_websocket(de['optionname'])
                                                except:
                                                    pass
                                                #print('gggg')
                                                if de['optionname'] not in list(self.prices.keys()):
                                                    #print('he')
                                                    print(self.api.get_quotes(itrade['exch'],de['optionname']))
                                                    self.prices[de['optionname']]=float(self.api.get_quotes(itrade['exch'],str(de['optiontoken']))['lp'])
                                                    print(de['optionname'])
                                                    print(self.prices)
                                            itrade['pos'][i]['optionexit']=self.prices[de['optionname']]
                                        else:
                                            if trade['symbol'] in self.Mcxlist:
                                                futureprices=float(self.prices[(str(trade['symbol']))])
                                            else:
                                                futureprices=float(self.prices[(str(trade['symbol']+'-I'))])
                                            
                                            itrade['pos'][i]['optionexit']=futureprices#float(self.prices[(str(trade['symbol']+'-I'))])
                                        itrade['pos'][i]['cpnl']=np.where(itrade['pos'][i]['side']=='BUY',float(float(itrade['pos'][i]['optionexit']-itrade['pos'][i]['optionentry'])*int(itrade['pos'][i]['optionlot'])*int(itrade['pos'][i]['lot'])),float(float(itrade['pos'][i]['optionentry']-itrade['pos'][i]['optionexit'])*int(itrade['pos'][i]['optionlot'])*int(itrade['pos'][i]['lot'])))
                                        itrade['pos'][i]['cpnl']=int(itrade['pos'][i]['cpnl'])
                                        pnl=pnl+itrade['pos'][i]['cpnl']
                                        itrade['pos'][i]['current_price']=self.prices[itrade['pos'][i]['symbol']]
                                        
                                        #print(itrade['pos'][i])
                                        if trade['tptrigger_type'] == 'On Spot':
                                            if trade['direction_type'] == 'Up Side':
                                                tp1=itrade['pos'][i]['current_price']>=(itrade['pos'][i]['entry_price']+trade['tp1'])
                                                tp2=itrade['pos'][i]['current_price']>=(itrade['pos'][i]['entry_price']+trade['tp2'])
                                                sl=itrade['pos'][i]['current_price']<=(itrade['pos'][i]['entry_price']-trade['sl'])
                                            elif trade['direction_type'] == 'Dn Side':
                                                tp1=itrade['pos'][i]['current_price']<=(itrade['pos'][i]['entry_price']-trade['tp1'])
                                                tp2=itrade['pos'][i]['current_price']<=(itrade['pos'][i]['entry_price']-trade['tp2'])
                                                sl=itrade['pos'][i]['current_price']>=(itrade['pos'][i]['entry_price']+trade['sl'])
                                        elif trade['tptrigger_type'] == 'On Future':
                                            if 'futureprice' in itrade['pos'][i]:
                                                if trade['direction_type'] == 'Up Side':
                                                    tp1=itrade['pos'][i][itrade['pos'][i]['symbol']+'-I']>=(itrade['pos'][i]['entry_price']+trade['tp1'])
                                                    tp2=itrade['pos'][i][itrade['pos'][i]['symbol']+'-I']>=(itrade['pos'][i]['entry_price']+trade['tp2'])
                                                    sl=itrade['pos'][i][itrade['pos'][i]['symbol']+'-I']<=(itrade['pos'][i]['entry_price']-trade['sl'])
                                                elif trade['direction_type'] == 'Dn Side':
                                                    tp1=itrade['pos'][i][itrade['pos'][i]['symbol']+'-I']<=(itrade['pos'][i]['entry_price']-trade['tp1'])
                                                    tp2=itrade['pos'][i][itrade['pos'][i]['symbol']+'-I']<=(itrade['pos'][i]['entry_price']-trade['tp2'])
                                                    sl=itrade['pos'][i][itrade['pos'][i]['symbol']+'-I']>=(itrade['pos'][i]['entry_price']+trade['sl'])


                                        if trade['sltrigger_type'] == 'On Spot':
                                            if trade['direction_type'] == 'Up Side':
                                                sl=itrade['pos'][i]['current_price']<=(itrade['pos'][i]['entry_price']-trade['sl'])
                                            elif trade['direction_type'] == 'Dn Side':
                                                sl=itrade['pos'][i]['current_price']>=(itrade['pos'][i]['entry_price']+trade['sl'])
                                        elif trade['sltrigger_type'] == 'On Future':
                                            if 'futureprice' in itrade['pos'][i]:
                                                if trade['direction_type'] == 'Up Side':
                                                    sl=itrade['pos'][i][itrade['pos'][i]['symbol']+'-I']<=(itrade['pos'][i]['entry_price']-trade['sl'])
                                                elif trade['direction_type'] == 'Dn Side':
                                                    sl=itrade['pos'][i][itrade['pos'][i]['symbol']+'-I']>=(itrade['pos'][i]['entry_price']+trade['sl'])
                                        #print('113')
                                    #print('1131')
                                    itrade['pnl']=pnl
                                    #print('114')
                                    #print((pd.DataFrame([itrade]).to_dict('records')))
                                    userr=trade['user']
                                    #print('12')
                                    reason=''
                                    if 'pnl' in list(trade.keys()) and float(itrade['pnl'])>float(trade['pnl']):
                                        pnl=float(itrade['pnl'])
                                        reason=f'Profit Exit pnl is {str(pnl)} '
                                        Signal=True
                                    if Signal or (trade['status'] in ['paused','closed']) :#or (itrade['decision']=='exitit'):
                                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### USER EXIT HIT ### {reason}')
                                        #trade['lot']=0
                                        itrade['reason']=f'{str(datetime.datetime.now())} :: {userr} :: ### USER EXIT HIT ### {reason}'
                                        
                                        itrade['status']='close'
                                        trade['position']='out'

                                        for trad in itrade['pos'][::-1]:

                                            if trad['live']:
                                                lot=trad['lot']
                                                #place_trade('NFO',trade['EntryOption'], trade['Lot'], 'sell')
                                                z=self.broker_collection.find_one({'user':trade['user']})
                                                if z['selectedbroker']=='shoonya':
                                                    dire='S'
                                                    if 'SELL' in trad['side']:
                                                        dire='B'
                                                    ret = self.shoonya[trad['user']].place_order(buy_or_sell=dire, product_type='M',
                                                        exchange=trad['exch'], tradingsymbol=trad['optionname'], 
                                                        quantity=int(trad['optionlot'])*int(trad['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                                        retention='DAY', remarks='my_order_001')
                                                elif z['selectedbroker']=='aliceblue':
                                                    dire=TransactionType.Sell 
                                                    if 'SELL' in trad['side']:
                                                        dire=TransactionType.Buy 

                                                    instrument=self.alice[trade['user']].get_instrument_by_symbol(trad['exch'], trad['optionname'])
                                                    ret=self.alice[trade['user']].place_order(transaction_type =dire,
                                                                 instrument = instrument,
                                                                 quantity =int(trad['optionlot'])*int(trad['lot']),
                                                                 order_type = OrderType.Market,
                                                                 product_type =ProductType.Delivery,
                                                                 price = 0.0,
                                                                 trigger_price = None,
                                                                 stop_loss = None,
                                                                 square_off = None,
                                                                 trailing_sl = None,
                                                                 is_amo = False,
                                                                 order_tag='order1')    
                                        trade['timetowait']=int(datetime.datetime.now().timestamp())+int((int(self.timeswitch[trade['timeframe']])*60))
                                        print('13')

                                        itrade['exittime']=int(datetime.datetime.now().timestamp())
                                        
                                        trade['status']='paused'
                                        #del itrade['_id']
                                        if 'usetype' in list(trade.keys()) and trade['usetype']==True:
                                            trade['status']='opened'
                                        self.strategy_collection.update_one({'botcode': trade['botcode']}, {'$set': trade })

                                    self.opositions_collection.update_one({'_id':itrade['_id']}, {'$set': itrade })
                                        
                                    #print(itrade)
                                    
 


                        if  trade['position']=='out' and trade['status']=='opened' and (datetime.datetime.now().time()>datetime.datetime.strptime(trade['afterentrytime'], '%H:%M').time()) and trade['timetowait'] <= int(datetime.datetime.now().timestamp()):
                                #print('ifddddddddddddddd')
                                #self.strategy_collection.update_one({'botcode': trade['botcode'],'user':trade['user']}, {'$set': {'position':'out'} })
                                Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                                positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                                if Intraday or positional or self.testmode:
                                    Signal=False
                                    sig=False
                                    if 'None' not in trade['method']:
                                        if trade['direction_type']=='Up Side':
                                            if df1['buySignal'].iloc[-1]==0:# and df1['buySignal'].iloc[-2]==1 :
                                                if trade['trigger_price']!=0:
                                                    if trade['comparator_type'] == '>=' and trade['direction_type']=='Up Side' and trade['trigger_price']> self.prices[trade['symbol']]:
                                                        sig=True
                                                    elif trade['comparator_type'] == '<=' and trade['direction_type']=='Up Side' and  trade['trigger_price'] < self.prices[trade['symbol']]:
                                                        sig=True
                                                else:
                                                    sig=True
                                                if sig:
                                                    Signal=True
                                        else:
                                            if df1['sellSignal'].iloc[-1]==0:# and df1['sellSignal'].iloc[-2]==1:
                                                if trade['trigger_price']!=0:
                                                    if trade['comparator_type'] == '>=' and trade['direction_type']=='Dn Side' and trade['trigger_price']< self.prices[trade['symbol']]:
                                                        sig=True
                                                    if trade['comparator_type'] == '<=' and trade['direction_type']=='Dn Side' and  trade['trigger_price']> self.prices[trade['symbol']]:
                                                        sig=True
                                                    #print('cond4')
                                                else:
                                                    sig=True
                                                if sig:
                                                    Signal=True
                                    else:
                                        if trade['trigger_price']!=0 and 'None' in trade['method']:
                                            if trade['comparator_type'] == '>=' and trade['direction_type']=='Up Side' and trade['trigger_price']< self.prices[trade['symbol']]:
                                                Signal=True
                                    
                                            if trade['comparator_type'] == '>=' and trade['direction_type']=='Dn Side' and trade['trigger_price']< self.prices[trade['symbol']]:
                                                Signal=True
                                            if trade['comparator_type'] == '<=' and trade['direction_type']=='Up Side' and trade['trigger_price']> self.prices[trade['symbol']]:
                                                Signal=True
                                            if trade['comparator_type'] == '<=' and trade['direction_type']=='Dn Side' and trade['trigger_price']> self.prices[trade['symbol']]:
                                                Signal=True
                                    if Signal:
                                        poss=[]
                                        ztrade=pd.DataFrame(trade['legs'])
                                        ztrade=ztrade.sort_values(by='side')

                                        
                                        exch = 'NFO' if trade['symbol'] not in self.Mcxlist else 'MCX'
                                        for trad in ztrade.to_dict('records'):
                                            if 'FUT' in trad['option']:
                                                #print("Futures option detected")
                                                option, optionlot, optionexpiry, optiontoken = self.MainFutureSelect(trade['symbol'], trad['expiry'])
                                                print(f"MainFutureSelect returned: option={option}, lot={optionlot}, expiry={optionexpiry}, token={optiontoken}")
                                                rollover1 = datetime.datetime.strptime(f"{optionexpiry} {trade['RolloverTime']}", "%Y-%m-%d %H:%M")
                                                if (datetime.datetime.now() + datetime.timedelta(days=trade['DaysHead'])) >= rollover1:
                                                    trad['expiry'] = 'Next Month' if 'Current Month' in trad['expiry'] else trad['expiry']
                                                    option, optionlot, optionexpiry, optiontoken = self.MainFutureSelect(trade['symbol'], trad['expiry'])
                                                    print(f"MainFutureSelect updated returned: option={option}, lot={optionlot}, expiry={optionexpiry}, token={optiontoken}")

                                                #print(f"Final Futures details: option={option}, lot={optionlot}, expiry={optionexpiry}, token={optiontoken}")
                                            else:
                                                option, optionlot, optionexpiry, optiontoken = self.MainOptionSelect( trade['symbol'], trad['option'], int(trad['strike']), trad['expiry']                              )
                                                print(f"MainOptionSelect returned: option={option}, lot={optionlot}, expiry={optionexpiry}, token={optiontoken}")
                                                rollover1 = datetime.datetime.strptime(f"{optionexpiry} {trade['RolloverTime']}", "%Y-%m-%d %H:%M")
                                                if (datetime.datetime.now() + datetime.timedelta(days=trade['DaysHead'])) >= rollover1:
                                                    trad['expiry'] = 'Next Week' if 'Current Week' in trad['expiry'] else 'Next Month' if 'Current Month' in trad['expiry'] else trad['expiry']
                                                    option, optionlot, optionexpiry, optiontoken = self.MainOptionSelect(  trade['symbol'], trad['option'], int(trad['strike']), trad['expiry'])
                                                
                                        for trad in ztrade.to_dict('records'):
                                            if 'FUT' in trad['option']:
                                                #print("Futures option detected")
                                                option, optionlot, optionexpiry, optiontoken = self.MainFutureSelect(trade['symbol'], trad['expiry'])
                                                print(f"MainFutureSelect returned: option={option}, lot={optionlot}, expiry={optionexpiry}, token={optiontoken}")
                                                rollover1 = datetime.datetime.strptime(f"{optionexpiry} {trade['RolloverTime']}", "%Y-%m-%d %H:%M")
                                                if (datetime.datetime.now() + datetime.timedelta(days=trade['DaysHead'])) >= rollover1:
                                                    trad['expiry'] = 'Next Month' if 'Current Month' in trad['expiry'] else trad['expiry']
                                                    option, optionlot, optionexpiry, optiontoken = self.MainFutureSelect(trade['symbol'], trad['expiry'])
                                                    print(f"MainFutureSelect updated returned: option={option}, lot={optionlot}, expiry={optionexpiry}, token={optiontoken}")

                                                #print(f"Final Futures details: option={option}, lot={optionlot}, expiry={optionexpiry}, token={optiontoken}")
                                            else:
                                                option, optionlot, optionexpiry, optiontoken = self.MainOptionSelect( trade['symbol'], trad['option'], int(trad['strike']), trad['expiry']                              )
                                                print(f"MainOptionSelect returned: option={option}, lot={optionlot}, expiry={optionexpiry}, token={optiontoken}")
                                                rollover1 = datetime.datetime.strptime(f"{optionexpiry} {trade['RolloverTime']}", "%Y-%m-%d %H:%M")
                                                if (datetime.datetime.now() + datetime.timedelta(days=trade['DaysHead'])) >= rollover1:
                                                    trad['expiry'] = 'Next Week' if 'Current Week' in trad['expiry'] else 'Next Month' if 'Current Month' in trad['expiry'] else trad['expiry']
                                                    option, optionlot, optionexpiry, optiontoken = self.MainOptionSelect(  trade['symbol'], trad['option'], int(trad['strike']), trad['expiry'])
                                                
                                            if trade['live']:
                                                lot=optionlot
                                                #place_trade('NFO',trade['EntryOption'], trade['Lot'], 'sell')
                                                z=self.broker_collection.find_one({'user':trade['user']})
                                                if z['selectedbroker']=='shoonya':
                                                    dire='B'
                                                    if 'SELL' in trad['side']:
                                                        dire='S'
                                                    ret = self.shoonya[trade['user']].place_order(buy_or_sell=dire, product_type='M',
                                                        exchange=exch, tradingsymbol=option, 
                                                        quantity=int(optionlot)*int(trad['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                                        retention='DAY', remarks='my_order_001')
                                                elif z['selectedbroker']=='aliceblue':
                                                    dire=TransactionType.Buy 
                                                    if 'SELL' in trad['side']:
                                                        dire=TransactionType.Sell 

                                                    instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, option)
                                                    ret=self.alice[trade['user']].place_order(transaction_type =dire,
                                                                 instrument = instrument,
                                                                 quantity = int(optionlot)*int(trad['lot']),
                                                                 order_type = OrderType.Market,
                                                                 product_type =ProductType.Delivery,
                                                                 price = 0.0,
                                                                 trigger_price = None,
                                                                 stop_loss = None,
                                                                 square_off = None,
                                                                 trailing_sl = None,
                                                                 is_amo = False,
                                                                 order_tag='order1')

                                                    print(ret)
                                                #print(self.prices)
                                                option1=option
                                                if trade['symbol'] in self.Mcxlist:
                                                    futureprices=float(self.prices[(str(trade['symbol']))])
                                                else:
                                                    futureprices=float(self.prices[(str(trade['symbol']+'-I'))])
                                                
                                                if 'FUT' in trad['option'] and trade['symbol'] not in self.Mcxlist:
                                                    option=(str(trade['symbol']+'-I'))
                                                elif 'FUT' in trad['option'] and trade['symbol'] in self.Mcxlist:
                                                    option=(str(trade['symbol']))
                                                print('hellll')
                                                pos={'user':str(trade['user']),'botname':trade['botname'],'time':int(datetime.datetime.now().timestamp()),'symbol':trade['symbol'],'entry_price':float(self.prices[trade['symbol']])
                                                ,'side':trad['side'],'status':"open",'pnl':0,'lot':trad['lot'],'type':trad['option'],
                                                'optionentry':float(self.prices[option]),'optionexit':float(self.prices[option]),'optionlot':int(optionlot),'optionexpiry':str(optionexpiry),
                                                'optionname':str(option1), 'pnlhalf':0,"decision":"intrade",'live':trade['live'],
                                                'exch':exch,'current_price':float(self.prices[trade['symbol']]),'botcode':trade['botcode'],'optiontoken':int(optiontoken),'trail_stoploss':0,'futureprice':futureprices}

                                                poss.append(pos)
                                                print(pos)

                                        pos1={'user':str(trade['user']),'botname':trade['botname'],'time':int(datetime.datetime.now().timestamp()),'symbol':trade['symbol'],'status':"open",'live':trade['live'],
                                                'exch':exch,'botcode':trade['botcode'],'pos':poss}

                                        self.opositions_collection.insert_one(pos1)
                                        self.strategy_collection.update_one({'botcode': trade['botcode']}, {'$set': {'position': 'in'}})
            except Exception as e:
                print(f"Error in FRACTALNUBIATIMEHEDGEOPTIONORDER: {e} ") 










    def FRACTALHEDGEORDER(self,trade):
        #signal-1 for buy -1 for sell
        if ((trade['user'] in self.userloggedin) and (datetime.date.today().weekday() < self.marketdays)):
            try:
                if trade:
                    symbol=trade['symbol']

                    trades=list(self.opositions_collection.find({'botcode':trade['botcode'],'status':'open','user':trade['user']}))
                    if len(trades)>0:
                        if trade['position']=='out':
                            trade['position']='in'
                        #trade['position']='in'
                    #if len(trades)==0:
                    trade['decision']='intrade'
                    if 'Expiry1' not in trade:
                        trade['Expiry1']=trade['Expiry']
                    if trade['option_type']=='FUT':
                        trade['Expiry']=trade['Expiry1']
                    if trade['status']=='opened':
                        if trade['method']:
                            if trade['status']=='opened':
                                if  len(self.dataframes[symbol]) >0:#.empty:
                                    tf='1m'
                                    tf=trade['timeframe']
                                    df=self.dataframes[symbol].iloc[-self.candleswitch[tf]:]
                                    df['date']=pd.to_datetime(df['time'],format='%d-%m-%Y %H:%M:%S')#+pd.to_timedelta(1,'minutes')
                                    df['dates']=df['date'].dt.date
                                    df.set_index('date', inplace = True)
                                    if trade['symbol']=='CRUDEOIL':
                                        df=df.between_time('8:59', '23:55')
                                    else:
                                        df=df.between_time('9:14', '15:30')
                                    gp = df.groupby('dates')
                                    dfList = []
                                    for k, res in gp:
                                        resampledf = res.resample('{}T'.format(self.timeswitch[tf]), origin='start').agg({'open': 'first', 
                                                                       'high': 'max', 
                                                                     'low': 'min', 
                                                                     'close': 'last','volume':'sum'})
                                        resampledf.reset_index(inplace=True)
                                        dfList.append(resampledf)
                                    df1 = pd.concat(dfList,ignore_index = True)
                                    df=df.reset_index()
                                    lasttimedate=df1['date'].iloc[-1]+pd.to_timedelta(int(self.timeswitch[tf])-1,'minutes')
                                    if lasttimedate==df['date'].iloc[-1]:
                                        df1=df1
                                    else:
                                        df1=df1.iloc[:-1]
                                    Signal=0
                                    df1['TopCount'] = 0
                                    df1['BotCount'] = 0
                                    df1['TopFractals'] = np.nan
                                    df1['BotFractals'] = np.nan
                                    
                                    df1=self.alligatormain(df1)

                                    df1['TopFractals'].fillna(method='ffill', inplace=True)
                                    df1['BotFractals'].fillna(method='ffill', inplace=True)


                                    df1['bullishTrend2'] = (df1['close'] > df1['Jaw']) & (df1['close'] > df1['Teeth']) & (df1['close'] > df1['Lips'])
                                    df1['bearishTrend2'] = (df1['close'] < df1['Jaw']) & (df1['close'] < df1['Teeth']) & (df1['close'] < df1['Lips'])
                                    df1['buysl']=df1['close'] < df1['Teeth']
                                    df1['sellsl']=df1['close'] > df1['Teeth']
                                    
                                    df1['buySignal'] = np.where( (df1['TopFractals']==df1['TopFractals'].shift(1))&(df1['close'].shift(1) < df1['TopFractals']) & (df1['close'] > df1['TopFractals']) & (df1['bullishTrend2']==True) & (df1['Lips']<df1['open'])& (df1['Jaw']<df1['open'])& (df1['Teeth']<df1['open']),0,1)
                                    df1['sellSignal'] = np.where( (df1['BotFractals'].shift(1)== df1['BotFractals'])&(df1['close'].shift(1) > df1['BotFractals']) & (df1['close'] < df1['BotFractals']) & (df1['bearishTrend2']==True) & (df1['Lips']>df1['open'])& (df1['Jaw']>df1['open'])& (df1['Teeth']>df1['open']),0,1)
                                    if symbol not in list(self.fractalbreakoutexit.keys()):
                                        self.fractalbreakoutexit[symbol]=False
                                
                                    if symbol not in list(self.fractalbreakoutexitsell.keys()):
                                        self.fractalbreakoutexitsell[symbol]=False
                                    self.fractalbreakoutexit[symbol]=df1['buysl'].iloc[-1]
                                    self.fractalbreakoutexitsell[symbol]=df1['sellsl'].iloc[-1]

                                    #print(df1)
                        if  trade['position']=='out' and trade['status']=='opened':
                            
                                #self.strategy_collection.update_one({'botcode': trade['botcode'],'user':trade['user']}, {'$set': {'position':'out'} })
                                Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                                positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                                if Intraday or positional or self.testmode:
                                    #print(trade)

                                    '''{'_id': ObjectId('66e7e8c513789385134fe71a'), 'entry_id': 0, 'time': 1726921743, 'user': 'kinguniverse129',
                                     'symbol': 'BANKNIFTY', 'botname': 'Bottytrtr', 'direction_type': 'Up Side', 'method': True, 'timeframe': '1m',
                                      'trigger_price': 0.0, 'comparator_type': '>=', 'trigger_type': 'On Spot', 'sltrigger_type': 'On Spot', 'tptrigger_type': 'On Spot'
                                      , 'option_type': 'CE', 'hedgeoption_type': 'CE', 'Expiry': 'Next Month', 'Expiry1': 'Current Month',
                                       'hedgeExpiry': 'CurrentWeek', 'strike': 0, 'hedgestrike': 2, 'lot': 2, 'initiallot': 2, 'trail': 0, 'trail_stoploss': 50,
                                        'tpprice': True, 'slprice': True, 'tp_1qty': 50, 'tp_2qty': 100, 'tp1': 50.0, 'tp2': 100.0, 'sl': 50.0,
                                         'status': 'opened', 'DaysHead': 0, 'RolloverTime': '13:01', 'StartTime': '09:17', 'ExitTime': '15:20',
                                          'strategy': 'FRACTALHEDGEORDER', 'botcode': 'Bottytrtr_65846219a13b70b29cae0a1f_1726474437_6353854816', 'live': True, 
                                          'Intraday': False, 'BSmode': True, 'position': 'out', 'exittime': 1726921743, 'expiry': 'Current Month', 
                                          'expiry1': 'Current Month', 'hedgeexpiry': 'Current Month', 'direction': 'B', 'hedgedirection': 'S', 
                                          'hedgerollover': True, 'decision': 'intrade'}'''
                                    if trade['method']:
                                        if trade['direction_type']=='Up Side':
                                            print('buy triggered')
                                            #print(trade)
                                            if trade['BSmode']:
                                                Signal=1
                                                #print('cond1')
                                                heg={}
                                                direc={}
                                                if 'S' in trade['hedgedirection']:
                                                    print('Initialize Hedge Position Main is Buy')
                                                    if trade['direction']=='B':
                                                        direc=self.HOBUY(trade,trade['option_type'],Signal)
                                                    else:
                                                        direc=self.HOSELL(trade,trade['option_type'],Signal)
                                                    print('Initialize Main Position Second is Sell')
                                                    if trade['hedgedirection']=='S':
                                                        heg=self.HOSELL(trade,trade['hedgeoption_type'],Signal,mode='hedge')
                                                    else:
                                                        heg=self.HOBUY(trade,trade['hedgeoption_type'],Signal,mode='hedge')

                                                    stor=[heg,direc]
                                                else:

                                                    print('Initialize Hedge Position Main is Sell')
                                                    if trade['hedgedirection']=='S':
                                                        heg=self.HOSELL(trade,trade['hedgeoption_type'],Signal,mode='hedge')
                                                    else:
                                                        heg=self.HOBUY(trade,trade['hedgeoption_type'],Signal,mode='hedge')
                                                    print('Initialize Main Position Second is Buy')
                                                    if trade['direction']=='B':
                                                        direc=self.HOBUY(trade,trade['option_type'],Signal)
                                                    else:
                                                        direc=self.HOSELL(trade,trade['option_type'],Signal)
                                                    stor=[heg,direc]

                                                pos={'botcode':trade['botcode'],'botname':trade['botname'],'user':trade['user'],'time':int(datetime.datetime.now().timestamp()),'status':'open','positions':stor,'pnl':0,'Duration':trade['Intraday'],'user':trade['user'],}
                                                self.ohedgepositions_collection.insert_one(pos)
                                                self.strategy_collection.update_one({'botcode': trade['botcode']}, {'$set': {'position':'in'} })
                                                print(heg)
                                                print(direc)
                                                time.sleep(30)


                      
                    if trade['position']=='in':
                        #print(trade)
                        if trade['BSmode']:
                            if 'FUT' == trade['option_type']:
                                #self.HFOEEXIT(trade)
                                print('d')
                            else:
                                self.HOEBUYEXIT(trade)
                                #print('g')


                    
            except Exception as e:
                print(f"Error in FRACTALHEDGEORDER: {e} {trade}")    

    def FOEEXIT(self,trade):
        #if trade['side']=='CE':
        try:
            config=trade
            #print(self.prices)
            #print(config)
            trades=list(self.opositions_collection.find({'botcode':config['botcode'],'status':'open','user':trade['user']}))
            if len(trades)==0:
                self.strategy_collection.update_one({'botcode': trade['botcode'],'user':trade['user']}, {'$set': {'position':'out'} })
            for trade in trades:
                if trade is not None:
                    self.add_symbol_to_websocket(trade['optionname'])
                    if trade['optionname'] in list(self.prices.keys()):
                        trade['current_price']=self.prices[trade['optionname']]
                        trade['optionexit']=self.prices[trade['optionname']]
                    elif trade['optionname'] in list(self.sprices.keys()):
                        trade['current_price']=self.sprices[trade['optionname']]
                        trade['optionexit']=self.sprices[trade['optionname']]
                    else:
                        trade['current_price']=self.prices[trade['symbol']]
                        trade['optionexit']=self.prices[trade['symbol']]
                    #print(trade)
                    perlotpnl=0
                    if 'SELL' == trade['side']:
                        trade['pnl']=int((trade['optionentry']-trade['optionexit'])*trade['lot']*trade['optionlot'])
                        perlotpnl=int((trade['optionentry']-trade['optionexit'])*trade['optionlot'])
                    else:
                        trade['pnl']=int((trade['optionexit']-trade['optionentry'])*trade['lot']*trade['optionlot'])
                        perlotpnl=int((trade['optionexit']-trade['optionentry'])*trade['optionlot'])
                    userr=trade['user']
                    rollover=datetime.datetime.strptime(trade['optionexpiry'], "%Y-%m-%d")-datetime.timedelta(days=config['DaysHead'])
                    rollover=str(rollover.date())
                    if config['trail']==1:
                        if 'trail_stoploss' not in list(trade.keys()):
                            trade['trail_stoploss']=0
                        kti=config['trail_stoploss']*2
                        dti=int(perlotpnl/config['trail_stoploss'])

                        if perlotpnl>=kti and trade['trail_stoploss']==0:
                            
                            trade['trail_stoploss']=config['trail_stoploss']
                        elif perlotpnl>=kti and trade['trail_stoploss'] !=0:
                            fti=int(trade['trail_stoploss']/config['trail_stoploss'])
                            #if fti >1:
                            if (dti-fti) > 1:
                                trade['trail_stoploss']=trade['trail_stoploss']+config['trail_stoploss']
                    else:
                        trade['trail_stoploss']=0


                    tp1=False
                    tp2=False
                    sl=False
                    if config['tptrigger_type'] == 'On Premium':
                        if trade['option_type'] in ['CE','PE']:
                            tp1=pricesss>=(trade['optionentry']+config['tp1'])
                            tp2=pricesss>=(trade['optionentry']+config['tp2'])
                            sl=pricesss<=(trade['optionentry']-config['sl'])
                    elif config['tptrigger_type'] == 'On Spot':
                        if config['direction_type'] == 'Up Side':
                            tp1=trade['current_price']>=(trade['entry_price']+config['tp1'])
                            tp2=trade['current_price']>=(trade['entry_price']+config['tp2'])
                            sl=trade['current_price']<=(trade['entry_price']-config['sl'])
                        elif config['direction_type'] == 'Dn Side':
                            tp1=trade['current_price']<=(trade['entry_price']-config['tp1'])
                            tp2=trade['current_price']<=(trade['entry_price']-config['tp2'])
                            sl=trade['current_price']>=(trade['entry_price']+config['sl'])
                    elif config['tptrigger_type'] == 'On Future':
                        if 'futureprice' in trade:
                            if config['direction_type'] == 'Up Side':
                                tp1=trade[trade['symbol']+'-I']>=(trade['entry_price']+config['tp1'])
                                tp2=trade[trade['symbol']+'-I']>=(trade['entry_price']+config['tp2'])
                                sl=trade[trade['symbol']+'-I']<=(trade['entry_price']-config['sl'])
                            elif config['direction_type'] == 'Dn Side':
                                tp1=trade[trade['symbol']+'-I']<=(trade['entry_price']-config['tp1'])
                                tp2=trade[trade['symbol']+'-I']<=(trade['entry_price']-config['tp2'])
                                sl=trade[trade['symbol']+'-I']>=(trade['entry_price']+config['sl'])
                    
                    if config['sltrigger_type'] == 'On Premium':
                        if trade['option_type'] in ['CE','PE']:
                            sl=pricesss<=(trade['optionentry']-config['sl'])
                    elif config['sltrigger_type'] == 'On Spot':
                        if config['direction_type'] == 'Up Side':
                            sl=trade['current_price']<=(trade['entry_price']-config['sl'])
                        elif config['direction_type'] == 'Dn Side':
                            sl=trade['current_price']>=(trade['entry_price']+config['sl'])
                    elif config['sltrigger_type'] == 'On Future':
                        if 'futureprice' in trade:
                            if config['direction_type'] == 'Up Side':
                                sl=trade[trade['symbol']+'-I']<=(trade['entry_price']-config['sl'])
                            elif config['direction_type'] == 'Dn Side':
                                sl=trade[trade['symbol']+'-I']>=(trade['entry_price']+config['sl'])

                    if trade['symbol'] not in list(self.fractalbreakoutexit.keys()):
                        self.fractalbreakoutexit[trade['symbol']]=False
                
                    if trade['symbol'] not in list(self.fractalbreakoutexitsell.keys()):
                        self.fractalbreakoutexitsell[trade['symbol']]=False
                    Signal=False
                    if config['direction_type'] == 'Up Side':
                        Signal=self.fractalbreakoutexit[trade['symbol']]
                    elif config['direction_type'] == 'Dn Side':
                        Signal=self.fractalbreakoutexitsell[trade['symbol']]
                    #print(trade)
                    if tp1 and trade['lot']==trade['initial_lot']:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### Up side PNL TP1 HIT ### ')
                        #trade['lot']=0
                        
                        #config['position']='out'
                        pnlhalf=trade['pnl']/2
                        config['lot']=config['initiallot']
                        trade1=trade.copy()
                        if trade1['lot']==1:
                            trade1['lot']=1
                        elif trade1['lot']==2:
                            if config['tp_1qty'] in [25 ,75,50]:
                                trade1['lot']=1
                        elif trade1['lot']==3:
                            if config['tp_1qty'] in  [25 ,75,50]:
                                trade1['lot']=1
                        elif trade1['lot']>=4:
                            trade1['lot']=int((config['tp_1qty']/100)*trade1['lot'])
                        if trade['live']:

                            if trade['side']=='BUY':
                                self.mainsplitbuyexit(trade1,config)
                            else:
                                self.mainsplitsellexit(trade1,config)
                            
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        trade['lot']=trade['lot']-trade1['lot']
                        #del trade['_id']
                        trade['pnlhalf']=pnlhalf
                        if trade['lot']==0:
                            trade['status']='close'
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            config['status']='paused'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })

                    elif tp2 :
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ###  Up side PNL TP2 HIT ### ')
                        #trade['lot']=0
                        #return True
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        #del trade['_id']
                             
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':

                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            config['position']='out'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    elif sl :
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### Up side PNL SL HIT ### ')
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']

                        if trade['live']:
                            
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    elif Signal :
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### User Signal HIT ### ')
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']

                        if trade['live']:
                            
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    elif trade['decision']=='exitit':
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### USER EXIT HIT ### ')
                        #trade['lot']=0
                        
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    elif (trade['pnl'] <= (trade['trail_stoploss']*config['lot'])) and trade['trail_stoploss']!=0 and config['trail']==1:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### DAY TRAIL SL HIT ### ')
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']

                        if trade['live']:
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    elif config['status']=='paused':
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### BOT EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    elif config['status']=='closed':
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### BOT EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    
                    elif datetime.datetime.now().time()>datetime.datetime.strptime(config['ExitTime'], '%H:%M').time() and config['Intraday']:

                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### Intraday EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    

                    elif datetime.datetime.now().time()>datetime.datetime.strptime(config['RolloverTime'], '%H:%M').time() and ((str(datetime.date.today())==trade['optionexpiry']) or (str(datetime.date.today())==rollover)):

                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### Option Expiry EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    
                    
                    
                    trade['exittime']=int(datetime.datetime.now().timestamp())
                    #del trade['_id']
                    
                    self.opositions_collection.update_one({'_id':trade['_id'],'entry_id': trade['entry_id']}, {'$set': trade })
                del config['_id']
                if trade['status']=='close':
                    self.strategy_collection.update_one({'botcode': trade['botcode'],'user':trade['user']}, {'$set': config })
                #print('Cycle completed')
        except Exception as e:
            print(f"Error in FOEXIT: {e}")
    def FNOEEXIT(self,trade,Signal):
        #if trade['side']=='CE':
            #try:
            config=trade
            #print(self.prices)
            #print(config)
            trades=list(self.opositions_collection.find({'botcode':config['botcode'],'status':'open','user':trade['user']}))
            if len(trades)==0:
                self.strategy_collection.update_one({'botcode': trade['botcode'],'user':trade['user']}, {'$set': {'position':'out'} })
            for trade in trades:
                if trade is not None:
                    self.add_symbol_to_websocket(trade['optionname'])
                    if trade['optionname'] in list(self.prices.keys()):
                        trade['current_price']=self.prices[trade['optionname']]
                        trade['optionexit']=self.prices[trade['optionname']]
                    elif trade['optionname'] in list(self.sprices.keys()):
                        trade['current_price']=self.sprices[trade['optionname']]
                        trade['optionexit']=self.sprices[trade['optionname']]
                    else:
                        trade['current_price']=self.prices[trade['symbol']]
                        trade['optionexit']=self.prices[trade['symbol']]
                    #print(trade)
                    perlotpnl=0
                    if 'SELL' == trade['side']:
                        trade['pnl']=int((trade['optionentry']-trade['optionexit'])*trade['lot']*trade['optionlot'])
                        perlotpnl=int((trade['optionentry']-trade['optionexit'])*trade['optionlot'])
                    else:
                        trade['pnl']=int((trade['optionexit']-trade['optionentry'])*trade['lot']*trade['optionlot'])
                        perlotpnl=int((trade['optionexit']-trade['optionentry'])*trade['optionlot'])
                    userr=trade['user']
                    rollover=datetime.datetime.strptime(trade['optionexpiry'], "%Y-%m-%d")-datetime.timedelta(days=config['DaysHead'])
                    rollover=str(rollover.date())
                    if config['trail']==1:
                        if 'trail_stoploss' not in list(trade.keys()):
                            trade['trail_stoploss']=0
                        kti=config['trail_stoploss']*2
                        dti=int(perlotpnl/config['trail_stoploss'])

                        if perlotpnl>=kti and trade['trail_stoploss']==0:
                            
                            trade['trail_stoploss']=config['trail_stoploss']
                        elif perlotpnl>=kti and trade['trail_stoploss'] !=0:
                            fti=int(trade['trail_stoploss']/config['trail_stoploss'])
                            #if fti >1:
                            if (dti-fti) > 1:
                                trade['trail_stoploss']=trade['trail_stoploss']+config['trail_stoploss']
                    else:
                        trade['trail_stoploss']=0


                    tp1=False
                    tp2=False
                    sl=False
                    #print('kkkkkkkkkkkkkkkk')
                    if config['tptrigger_type'] == 'On Premium':
                        if trade['option_type'] in ['CE','PE']:
                            tp1=pricesss>=(trade['optionentry']+config['tp1'])
                            tp2=pricesss>=(trade['optionentry']+config['tp2'])
                            sl=pricesss<=(trade['optionentry']-config['sl'])
                    elif config['tptrigger_type'] == 'On Spot':
                        if config['direction_type'] == 'Up Side':
                            tp1=trade['current_price']>=(trade['entry_price']+config['tp1'])
                            tp2=trade['current_price']>=(trade['entry_price']+config['tp2'])
                            sl=trade['current_price']<=(trade['entry_price']-config['sl'])
                        elif config['direction_type'] == 'Dn Side':
                            tp1=trade['current_price']<=(trade['entry_price']-config['tp1'])
                            tp2=trade['current_price']<=(trade['entry_price']-config['tp2'])
                            sl=trade['current_price']>=(trade['entry_price']+config['sl'])
                    elif config['tptrigger_type'] == 'On Future':
                        if 'futureprice' in trade:
                            if config['direction_type'] == 'Up Side':
                                tp1=trade[trade['symbol']+'-I']>=(trade['entry_price']+config['tp1'])
                                tp2=trade[trade['symbol']+'-I']>=(trade['entry_price']+config['tp2'])
                                sl=trade[trade['symbol']+'-I']<=(trade['entry_price']-config['sl'])
                            elif config['direction_type'] == 'Dn Side':
                                tp1=trade[trade['symbol']+'-I']<=(trade['entry_price']-config['tp1'])
                                tp2=trade[trade['symbol']+'-I']<=(trade['entry_price']-config['tp2'])
                                sl=trade[trade['symbol']+'-I']>=(trade['entry_price']+config['sl'])
                    
                    if config['sltrigger_type'] == 'On Premium':
                        if trade['option_type'] in ['CE','PE']:
                            sl=pricesss<=(trade['optionentry']-config['sl'])
                    elif config['sltrigger_type'] == 'On Spot':
                        if config['direction_type'] == 'Up Side':
                            sl=trade['current_price']<=(trade['entry_price']-config['sl'])
                        elif config['direction_type'] == 'Dn Side':
                            sl=trade['current_price']>=(trade['entry_price']+config['sl'])
                    elif config['sltrigger_type'] == 'On Future':
                        if 'futureprice' in trade:
                            if config['direction_type'] == 'Up Side':
                                sl=trade[trade['symbol']+'-I']<=(trade['entry_price']-config['sl'])
                            elif config['direction_type'] == 'Dn Side':
                                sl=trade[trade['symbol']+'-I']>=(trade['entry_price']+config['sl'])

                    #print(trade)
                    if tp1 and trade['lot']==trade['initial_lot']:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### Up side PNL TP1 HIT ### ')
                        #trade['lot']=0
                        
                        #config['position']='out'
                        pnlhalf=trade['pnl']/2
                        config['lot']=config['initiallot']
                        trade1=trade.copy()
                        if trade1['lot']==1:
                            trade1['lot']=1
                        elif trade1['lot']==2:
                            if config['tp_1qty'] in [25 ,75,50]:
                                trade1['lot']=1
                        elif trade1['lot']==3:
                            if config['tp_1qty'] in  [25 ,75,50]:
                                trade1['lot']=1
                        elif trade1['lot']>=4:
                            trade1['lot']=int((config['tp_1qty']/100)*trade1['lot'])
                        print('ssssssssssss')
                        if trade['live']:

                            if trade['side']=='BUY':
                                self.mainsplitbuyexit(trade1,config)
                            else:
                                self.mainsplitsellexit(trade1,config)
                        print('enddddddddddd')
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        trade['lot']=trade['lot']-trade1['lot']
                        #del trade['_id']
                        trade['pnlhalf']=pnlhalf
                        if trade['lot']==0:
                            trade['status']='close'
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            config['status']='paused'
                            if config['usetype']==True:

                                config['status']='opened'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })

                    elif tp2 :
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ###  Up side PNL TP2 HIT ### ')
                        #trade['lot']=0
                        #return True
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        #del trade['_id']
                             
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':

                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'

                            if config['usetype']==True:

                                config['status']='opened'
                            config['position']='out'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    elif sl :
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### Up side PNL SL HIT ### ')
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        
                        if trade['live']:
                            
                            if trade['side']=='BUY':
                                print('ooooooooooooooooooooooooooooooooooooooooo')
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                        print('jjjjjjjjjjjjjjjjdsfdddddddddddddddddddd')
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'

                            if config['usetype']==True:

                                config['status']='opened'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    elif Signal :
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### User Signal HIT ### ')
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']

                        if trade['live']:
                            
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'

                            if 'usetype' in list(config.keys()) and config['usetype']==True:

                                config['status']='opened'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })

                    elif config['strategy']=='FRACTALNUBIATIMEORDER' and     (datetime.datetime.now().time()>datetime.datetime.strptime(config['ExitatTime'], '%H:%M').time()) :
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### USER EXIT HIT ### ')
                        #trade['lot']=0
                        
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            if 'usetype' in list(config.keys()) and config['usetype']==True:

                                config['status']='opened'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })


                    elif trade['decision']=='exitit':
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### USER EXIT HIT ### ')
                        #trade['lot']=0
                        
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            if 'usetype' in list(config.keys()) and config['usetype']==True:

                                config['status']='opened'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    elif (trade['pnl'] <= (trade['trail_stoploss']*config['lot'])) and trade['trail_stoploss']!=0 and config['trail']==1:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### DAY TRAIL SL HIT ### ')
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']

                        if trade['live']:
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            if 'usetype' in list(config.keys()) and config['usetype']==True:

                                config['status']='opened'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    elif config['status']=='paused':
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### BOT EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            if 'usetype' in list(config.keys()) and config['usetype']==True:

                                config['status']='opened'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    elif config['status']=='closed':
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### BOT EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            if 'usetype' in list(config.keys()) and config['usetype']==True:

                                config['status']='opened'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    
                    elif datetime.datetime.now().time()>datetime.datetime.strptime(config['ExitTime'], '%H:%M').time() and config['Intraday']:

                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### Intraday EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            if 'usetype' in list(config.keys()) and config['usetype']==True:

                                config['status']='opened'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    

                    elif datetime.datetime.now().time()>datetime.datetime.strptime(config['RolloverTime'], '%H:%M').time() and ((str(datetime.date.today())==trade['optionexpiry']) or (str(datetime.date.today())==rollover)):

                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### Option Expiry EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            if 'usetype' in list(config.keys()) and config['usetype']==True:

                                config['status']='opened'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    
                    
                    
                    trade['exittime']=int(datetime.datetime.now().timestamp())
                    #del trade['_id']
                    
                    self.opositions_collection.update_one({'_id':trade['_id'],'entry_id': trade['entry_id']}, {'$set': trade })
                del config['_id']
                if trade['status']=='close':
                    self.strategy_collection.update_one({'botcode': trade['botcode'],'user':trade['user']}, {'$set': config })
                #print('Cycle completed')
            #except Exception as e:
            #print(f"Error in FNOEXIT: {e}")
    def OEBUYEXIT(self,trade):
        #if trade['side']=='CE':

        try:
            config=trade
            #print(trade)
            #print(' iam noting')
            #print(self.prices)
            trades=list(self.opositions_collection.find({'botcode':config['botcode'],'status':'open','user':trade['user']}))
            #print(trades)
            if len(trades)==0:
                self.strategy_collection.update_one({'botcode': trade['botcode'],'user':trade['user']}, {'$set': {'position':'out'} })
            
            for trade in trades:
                if trade is not None:

                    if config['decision']=='exitit':
                        trade['decision']='exitit'
                        config['decision']='intrade'
                    opppp=self.add_symbol_to_websocket(trade['optionname'])
                    if self.websocketretry >10:
                        print('websocket repair')
                        print(self.prices)
                        
                        self.add_symbol_to_websocket(trade['optionname'])
                        if trade['optionname'] in list(self.prices.keys()):
                            self.websocketretry=0
                    if trade['optionname'] not in list(self.prices.keys()):
                        self.websocketretry=self.websocketretry+1
                    
                    if opppp:
                        trade['status']='close'
                        config['position']='out'
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        #del trade['_id']
                             
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                            return True
                    if trade['optionname'] in list(self.prices.keys()):
                        pricesss=float(self.prices[trade['optionname']])
                    elif trade['optionname'] in list(self.sprices.keys()):
                        pricesss=float(self.sprices[trade['optionname']])
                    else:
                        pricesss=float(self.prices[trade['optionname']])
                    trade['current_price']=self.prices[trade['symbol']]
                    trade['optionexit']=pricesss
                    trade['pnl']=int((pricesss-trade['optionentry'])*trade['lot']*trade['optionlot'])
                    perlotpnl=int((pricesss-trade['optionentry'])*trade['optionlot'])
                    userr=trade['user']
                    rollover=datetime.datetime.strptime(trade['optionexpiry'], "%Y-%m-%d")-datetime.timedelta(days=config['DaysHead'])
                    rollover=str(rollover.date())
                    if config['trail']==1:
                        if 'trail_stoploss' not in list(trade.keys()):
                            trade['trail_stoploss']=0
                        kti=config['trail_stoploss']*2
                        dti=int(perlotpnl/config['trail_stoploss'])
                        if perlotpnl>=kti and trade['trail_stoploss']==0:
                            trade['trail_stoploss']=config['trail_stoploss']
                        elif perlotpnl>=kti and trade['trail_stoploss'] !=0:
                            fti=int(trade['trail_stoploss']/config['trail_stoploss'])
                            #if fti >1:
                            if (dti-fti) > 1:
                                trade['trail_stoploss']=trade['trail_stoploss']+config['trail_stoploss']
                    else:
                        trade['trail_stoploss']=0
                    tp1=False
                    tp2=False
                    sl=False
                    if config['tptrigger_type'] == 'On Premium':
                        if trade['option_type'] in ['CE','PE']:
                            tp1=pricesss>=(trade['optionentry']+config['tp1'])
                            tp2=pricesss>=(trade['optionentry']+config['tp2'])
                            sl=pricesss<=(trade['optionentry']-config['sl'])
                    elif config['tptrigger_type'] == 'On Spot':
                        if config['direction_type'] == 'Up Side':
                            tp1=trade['current_price']>=(trade['entry_price']+config['tp1'])
                            tp2=trade['current_price']>=(trade['entry_price']+config['tp2'])
                            sl=trade['current_price']<=(trade['entry_price']-config['sl'])
                        elif config['direction_type'] == 'Dn Side':
                            tp1=trade['current_price']<=(trade['entry_price']-config['tp1'])
                            tp2=trade['current_price']<=(trade['entry_price']-config['tp2'])
                            sl=trade['current_price']>=(trade['entry_price']+config['sl'])
                    elif config['tptrigger_type'] == 'On Future':
                        if 'futureprice' in trade:
                            if config['direction_type'] == 'Up Side':
                                tp1=trade[trade['symbol']+'-I']>=(trade['entry_price']+config['tp1'])
                                tp2=trade[trade['symbol']+'-I']>=(trade['entry_price']+config['tp2'])
                                sl=trade[trade['symbol']+'-I']<=(trade['entry_price']-config['sl'])
                            elif config['direction_type'] == 'Dn Side':
                                tp1=trade[trade['symbol']+'-I']<=(trade['entry_price']-config['tp1'])
                                tp2=trade[trade['symbol']+'-I']<=(trade['entry_price']-config['tp2'])
                                sl=trade[trade['symbol']+'-I']>=(trade['entry_price']+config['sl'])
                    
                    if config['sltrigger_type'] == 'On Premium':
                        if trade['option_type'] in ['CE','PE']:
                            sl=pricesss<=(trade['optionentry']-config['sl'])
                    elif config['sltrigger_type'] == 'On Spot':
                        if config['direction_type'] == 'Up Side':
                            sl=trade['current_price']<=(trade['entry_price']-config['sl'])
                        elif config['direction_type'] == 'Dn Side':
                            sl=trade['current_price']>=(trade['entry_price']+config['sl'])
                    elif config['sltrigger_type'] == 'On Future':
                        if 'futureprice' in trade:
                            if config['direction_type'] == 'Up Side':
                                sl=trade[trade['symbol']+'-I']<=(trade['entry_price']-config['sl'])
                            elif config['direction_type'] == 'Dn Side':
                                sl=trade[trade['symbol']+'-I']>=(trade['entry_price']+config['sl'])
                    if trade['symbol'] not in list(self.fractalbreakoutexit.keys()):
                        self.fractalbreakoutexit[trade['symbol']]=False
                    if trade['symbol'] not in list(self.fractalbreakoutexitsell.keys()):
                        self.fractalbreakoutexitsell[trade['symbol']]=False
                    Signal=False
                    if config['direction_type'] == 'Up Side':
                        Signal=self.fractalbreakoutexit[trade['symbol']]
                    elif config['direction_type'] == 'Dn Side':
                        Signal=self.fractalbreakoutexitsell[trade['symbol']]
                    #print(trade)
                    if tp1 and trade['lot']==trade['initial_lot']:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### Up side PNL TP1 HIT ### ')
                        #trade['lot']=0
                        
                        #config['position']='out'
                        pnlhalf=trade['pnl']/2
                        config['lot']=config['initiallot']
                        trade1=trade.copy()
                        if trade1['lot']==1:
                            trade1['lot']=1
                        elif trade1['lot']==2:
                            if config['tp_1qty'] in [25 ,75,50]:
                                trade1['lot']=1
                        elif trade1['lot']==3:
                            if config['tp_1qty'] in  [25 ,75,50]:
                                trade1['lot']=1
                        elif trade1['lot']>=4:
                            trade1['lot']=int((config['tp_1qty']/100)*trade1['lot'])
                        if trade['live']:
                            self.mainsplitbuyexit(trade1,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        trade['lot']=trade['lot']-trade1['lot']
                        #del trade['_id']
                        trade['pnlhalf']=pnlhalf
                        if trade['lot']==0:
                            trade['status']='close'

                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            config['status']='paused'
                            if 'usetype' in list(config.keys()) and config['usetype']==True:

                                config['status']='opened'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })

                    elif tp2 :
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ###  Up side PNL TP2 HIT ### ')
                        #trade['lot']=0
                        #return True
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            self.mainbuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        #del trade['_id']
                             
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':

                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            if 'usetype' in list(config.keys()) and config['usetype']==True:

                                config['status']='opened'
                            config['position']='out'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    
                    elif sl :
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### Up side PNL SL HIT ### ')
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']

                        if trade['live']:
                            self.mainbuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            if 'usetype' in list(config.keys()) and config['usetype']==True:

                                config['status']='opened'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    elif Signal:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### USER Signal EXIT HIT ### ')
                        
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            self.mainbuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            if 'usetype' in list(config.keys()) and config['usetype']==True:

                                config['status']='opened'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    elif trade['decision']=='exitit':
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### USER EXIT HIT ### ')
                        #trade['lot']=0
                        
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            self.mainbuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            if 'usetype' in list(config.keys()) and config['usetype']==True:

                                config['status']='opened'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    elif (trade['pnl'] <= (trade['trail_stoploss']*config['lot'])) and trade['trail_stoploss']!=0 and config['trail']==1:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### DAY TRAIL SL HIT ### ')
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']

                        if trade['live']:
                            self.mainbuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            if 'usetype' in list(config.keys()) and config['usetype']==True:

                                config['status']='opened'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    elif config['status']=='paused':
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### BOT EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            self.mainbuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            if 'usetype' in list(config.keys()) and config['usetype']==True:

                                config['status']='opened'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    elif config['status']=='closed':
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### BOT EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            self.mainbuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            if 'usetype' in list(config.keys()) and config['usetype']==True:

                                config['status']='opened'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    
                    elif datetime.datetime.now().time()>datetime.datetime.strptime(config['ExitTime'], '%H:%M').time() and config['Intraday']:

                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### Intraday EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            self.mainbuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            if 'usetype' in list(config.keys()) and config['usetype']==True:

                                config['status']='opened'
                                if 'usetype' in list(config.keys()) and config['usetype']==True:

                                    config['status']='opened'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    

                    elif datetime.datetime.now().time()>datetime.datetime.strptime(config['RolloverTime'], '%H:%M').time() and ((str(datetime.date.today())==trade['optionexpiry']) or (str(datetime.date.today())==rollover)):

                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### Option Expiry EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            self.mainbuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            if 'usetype' in list(config.keys()) and config['usetype']==True:

                                config['status']='opened'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    trade['exittime']=int(datetime.datetime.now().timestamp())
                    #del trade['_id']
                         
                    self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                    if trade['status']=='close':

                        self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })

                    
                    #print('Cycle completed')
        except Exception as e:
            print(f"Error in OEBUYEXIT: {e}")
    def ONEBUYEXIT(self,trade,Signal):
        #if trade['side']=='CE':

        try:
            config=trade
            #print(trade)
            #print(' iam noting')
            #print(self.prices)
            trades=list(self.opositions_collection.find({'botcode':config['botcode'],'status':'open','user':trade['user']}))
            #print(trades)
            if len(trades)==0:
                self.strategy_collection.update_one({'botcode': trade['botcode'],'user':trade['user']}, {'$set': {'position':'out'} })
            
            for trade in trades:
                if trade is not None:

                    if config['decision']=='exitit':
                        trade['decision']='exitit'
                        config['decision']='intrade'
                    opppp=self.add_symbol_to_websocket(trade['optionname'])
                    if self.websocketretry >10:
                        print('websocket repair')
                        
                        self.add_symbol_to_websocket(trade['optionname'])
                        if trade['optionname'] in list(self.prices.keys()):
                            self.websocketretry=0
                    if trade['optionname'] not in list(self.prices.keys()):
                        self.websocketretry=self.websocketretry+1
                    
                    if opppp:
                        trade['status']='close'
                        config['position']='out'
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        #del trade['_id']
                             
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                            return True
                    if trade['optionname'] in list(self.prices.keys()):
                        pricesss=float(self.prices[trade['optionname']])
                    elif trade['optionname'] in list(self.sprices.keys()):
                        pricesss=float(self.sprices[trade['optionname']])
                    else:
                        pricesss=float(self.prices[trade['optionname']])
                    trade['current_price']=self.prices[trade['symbol']]
                    trade['optionexit']=pricesss
                    trade['pnl']=int((pricesss-trade['optionentry'])*trade['lot']*trade['optionlot'])
                    perlotpnl=int((pricesss-trade['optionentry'])*trade['optionlot'])
                    userr=trade['user']
                    rollover=datetime.datetime.strptime(trade['optionexpiry'], "%Y-%m-%d")-datetime.timedelta(days=config['DaysHead'])
                    rollover=str(rollover.date())
                    if config['trail']==1:
                        if 'trail_stoploss' not in list(trade.keys()):
                            trade['trail_stoploss']=0
                        kti=config['trail_stoploss']*2
                        dti=int(perlotpnl/config['trail_stoploss'])
                        if perlotpnl>=kti and trade['trail_stoploss']==0:
                            trade['trail_stoploss']=config['trail_stoploss']
                        elif perlotpnl>=kti and trade['trail_stoploss'] !=0:
                            fti=int(trade['trail_stoploss']/config['trail_stoploss'])
                            #if fti >1:
                            if (dti-fti) > 1:
                                trade['trail_stoploss']=trade['trail_stoploss']+config['trail_stoploss']
                    else:
                        trade['trail_stoploss']=0
                    tp1=False
                    tp2=False
                    sl=False
                    if config['tptrigger_type'] == 'On Premium':
                        if trade['option_type'] in ['CE','PE']:
                            tp1=pricesss>=(trade['optionentry']+config['tp1'])
                            tp2=pricesss>=(trade['optionentry']+config['tp2'])
                            sl=pricesss<=(trade['optionentry']-config['sl'])
                    elif config['tptrigger_type'] == 'On Spot':
                        if config['direction_type'] == 'Up Side':
                            tp1=trade['current_price']>=(trade['entry_price']+config['tp1'])
                            tp2=trade['current_price']>=(trade['entry_price']+config['tp2'])
                            sl=trade['current_price']<=(trade['entry_price']-config['sl'])
                        elif config['direction_type'] == 'Dn Side':
                            tp1=trade['current_price']<=(trade['entry_price']-config['tp1'])
                            tp2=trade['current_price']<=(trade['entry_price']-config['tp2'])
                            sl=trade['current_price']>=(trade['entry_price']+config['sl'])
                    elif config['tptrigger_type'] == 'On Future':
                        if 'futureprice' in trade:
                            if config['direction_type'] == 'Up Side':
                                tp1=trade[trade['symbol']+'-I']>=(trade['entry_price']+config['tp1'])
                                tp2=trade[trade['symbol']+'-I']>=(trade['entry_price']+config['tp2'])
                                sl=trade[trade['symbol']+'-I']<=(trade['entry_price']-config['sl'])
                            elif config['direction_type'] == 'Dn Side':
                                tp1=trade[trade['symbol']+'-I']<=(trade['entry_price']-config['tp1'])
                                tp2=trade[trade['symbol']+'-I']<=(trade['entry_price']-config['tp2'])
                                sl=trade[trade['symbol']+'-I']>=(trade['entry_price']+config['sl'])
                    
                    if config['sltrigger_type'] == 'On Premium':
                        if trade['option_type'] in ['CE','PE']:
                            sl=pricesss<=(trade['optionentry']-config['sl'])
                    elif config['sltrigger_type'] == 'On Spot':
                        if config['direction_type'] == 'Up Side':
                            sl=trade['current_price']<=(trade['entry_price']-config['sl'])
                        elif config['direction_type'] == 'Dn Side':
                            sl=trade['current_price']>=(trade['entry_price']+config['sl'])
                    elif config['sltrigger_type'] == 'On Future':
                        if 'futureprice' in trade:
                            if config['direction_type'] == 'Up Side':
                                sl=trade[trade['symbol']+'-I']<=(trade['entry_price']-config['sl'])
                            elif config['direction_type'] == 'Dn Side':
                                sl=trade[trade['symbol']+'-I']>=(trade['entry_price']+config['sl'])
                    if trade['symbol'] not in list(self.fractalbreakoutexit.keys()):
                        self.fractalbreakoutexit[trade['symbol']]=False
                    if trade['symbol'] not in list(self.fractalbreakoutexitsell.keys()):
                        self.fractalbreakoutexitsell[trade['symbol']]=False

                    #print(trade)
                    if tp1 and trade['lot']==trade['initial_lot']:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### Up side PNL TP1 HIT ### ')
                        #trade['lot']=0
                        
                        #config['position']='out'
                        pnlhalf=trade['pnl']/2
                        config['lot']=config['initiallot']
                        trade1=trade.copy()
                        if trade1['lot']==1:
                            trade1['lot']=1
                        elif trade1['lot']==2:
                            if config['tp_1qty'] in [25 ,75,50]:
                                trade1['lot']=1
                        elif trade1['lot']==3:
                            if config['tp_1qty'] in  [25 ,75,50]:
                                trade1['lot']=1
                        elif trade1['lot']>=4:
                            trade1['lot']=int((config['tp_1qty']/100)*trade1['lot'])
                        if trade['live']:
                            self.mainsplitbuyexit(trade1,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        trade['lot']=trade['lot']-trade1['lot']
                        #del trade['_id']
                        trade['pnlhalf']=pnlhalf
                        if trade['lot']==0:
                            trade['status']='close'
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            config['status']='paused'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })

                    elif tp2 :
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ###  Up side PNL TP2 HIT ### ')
                        #trade['lot']=0
                        #return True
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            self.mainbuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        #del trade['_id']
                             
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':

                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            config['position']='out'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    
                    elif sl :
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### Up side PNL SL HIT ### ')
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']

                        if trade['live']:
                            self.mainbuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    elif Signal:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### USER Signal EXIT HIT ### ')
                        
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            self.mainbuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })

                    elif config['strategy']=='FRACTALNUBIATIMEORDER' and     (datetime.datetime.now().time()>datetime.datetime.strptime(config['ExitatTime'], '%H:%M').time()) :
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### USER Signal EXIT HIT ### ')
                        
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            self.mainbuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    elif trade['decision']=='exitit':
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### USER EXIT HIT ### ')
                        #trade['lot']=0
                        
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            self.mainbuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    elif (trade['pnl'] <= (trade['trail_stoploss']*config['lot'])) and trade['trail_stoploss']!=0 and config['trail']==1:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### DAY TRAIL SL HIT ### ')
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']

                        if trade['live']:
                            self.mainbuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    elif config['status']=='paused':
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### BOT EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            self.mainbuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    elif config['status']=='closed':
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### BOT EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            self.mainbuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    
                    elif datetime.datetime.now().time()>datetime.datetime.strptime(config['ExitTime'], '%H:%M').time() and config['Intraday']:

                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### Intraday EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            self.mainbuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    

                    elif datetime.datetime.now().time()>datetime.datetime.strptime(config['RolloverTime'], '%H:%M').time() and ((str(datetime.date.today())==trade['optionexpiry']) or (str(datetime.date.today())==rollover)):

                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### Option Expiry EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            self.mainbuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    trade['exittime']=int(datetime.datetime.now().timestamp())
                    #del trade['_id']
                         
                    self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                    if trade['status']=='close':

                        self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })

                    
                    #print('Cycle completed')
        except Exception as e:
            print(f"Error in ONEBUYEXIT: {e}")

    def HFOEEXIT(self,trade):
        #if trade['side']=='CE':
        try:
            config=trade
            #print(self.prices)
            #print(config)
            trades=list(self.opositions_collection.find({'botcode':config['botcode'],'status':'open','user':trade['user']}))
            if len(trades)==0:
                self.strategy_collection.update_one({'botcode': trade['botcode'],'user':trade['user']}, {'$set': {'position':'out'} })
            for trade in trades:
                if trade is not None:
                    self.add_symbol_to_websocket(trade['optionname'])
                    if trade['optionname'] in list(self.prices.keys()):
                        trade['current_price']=self.prices[trade['optionname']]
                        trade['optionexit']=self.prices[trade['optionname']]
                    elif trade['optionname'] in list(self.sprices.keys()):
                        trade['current_price']=self.sprices[trade['optionname']]
                        trade['optionexit']=self.sprices[trade['optionname']]
                    else:
                        trade['current_price']=self.prices[trade['symbol']]
                        trade['optionexit']=self.prices[trade['symbol']]
                    #print(trade)
                    perlotpnl=0
                    if 'SELL' == trade['side']:
                        trade['pnl']=int((trade['optionentry']-trade['optionexit'])*trade['lot']*trade['optionlot'])
                        perlotpnl=int((trade['optionentry']-trade['optionexit'])*trade['optionlot'])
                    else:
                        trade['pnl']=int((trade['optionexit']-trade['optionentry'])*trade['lot']*trade['optionlot'])
                        perlotpnl=int((trade['optionexit']-trade['optionentry'])*trade['optionlot'])
                    userr=trade['user']
                    rollover=datetime.datetime.strptime(trade['optionexpiry'], "%Y-%m-%d")-datetime.timedelta(days=config['DaysHead'])
                    rollover=str(rollover.date())
                    if config['trail']==1:
                        if 'trail_stoploss' not in list(trade.keys()):
                            trade['trail_stoploss']=0
                        kti=config['trail_stoploss']*2
                        dti=int(perlotpnl/config['trail_stoploss'])

                        if perlotpnl>=kti and trade['trail_stoploss']==0:
                            
                            trade['trail_stoploss']=config['trail_stoploss']
                        elif perlotpnl>=kti and trade['trail_stoploss'] !=0:
                            fti=int(trade['trail_stoploss']/config['trail_stoploss'])
                            #if fti >1:
                            if (dti-fti) > 1:
                                trade['trail_stoploss']=trade['trail_stoploss']+config['trail_stoploss']
                    else:
                        trade['trail_stoploss']=0


                    tp1=False
                    tp2=False
                    sl=False
                    if config['tptrigger_type'] == 'On Premium':
                        if trade['option_type'] in ['CE','PE']:
                            tp1=pricesss>=(trade['optionentry']+config['tp1'])
                            tp2=pricesss>=(trade['optionentry']+config['tp2'])
                            sl=pricesss<=(trade['optionentry']-config['sl'])
                    elif config['tptrigger_type'] == 'On Spot':
                        if config['direction_type'] == 'Up Side':
                            tp1=trade['current_price']>=(trade['entry_price']+config['tp1'])
                            tp2=trade['current_price']>=(trade['entry_price']+config['tp2'])
                            sl=trade['current_price']<=(trade['entry_price']-config['sl'])
                        elif config['direction_type'] == 'Dn Side':
                            tp1=trade['current_price']<=(trade['entry_price']-config['tp1'])
                            tp2=trade['current_price']<=(trade['entry_price']-config['tp2'])
                            sl=trade['current_price']>=(trade['entry_price']+config['sl'])
                    elif config['tptrigger_type'] == 'On Future':
                        if 'futureprice' in trade:
                            if config['direction_type'] == 'Up Side':
                                tp1=trade[trade['symbol']+'-I']>=(trade['entry_price']+config['tp1'])
                                tp2=trade[trade['symbol']+'-I']>=(trade['entry_price']+config['tp2'])
                                sl=trade[trade['symbol']+'-I']<=(trade['entry_price']-config['sl'])
                            elif config['direction_type'] == 'Dn Side':
                                tp1=trade[trade['symbol']+'-I']<=(trade['entry_price']-config['tp1'])
                                tp2=trade[trade['symbol']+'-I']<=(trade['entry_price']-config['tp2'])
                                sl=trade[trade['symbol']+'-I']>=(trade['entry_price']+config['sl'])
                    
                    if config['sltrigger_type'] == 'On Premium':
                        if trade['option_type'] in ['CE','PE']:
                            sl=pricesss<=(trade['optionentry']-config['sl'])
                    elif config['sltrigger_type'] == 'On Spot':
                        if config['direction_type'] == 'Up Side':
                            sl=trade['current_price']<=(trade['entry_price']-config['sl'])
                        elif config['direction_type'] == 'Dn Side':
                            sl=trade['current_price']>=(trade['entry_price']+config['sl'])
                    elif config['sltrigger_type'] == 'On Future':
                        if 'futureprice' in trade:
                            if config['direction_type'] == 'Up Side':
                                sl=trade[trade['symbol']+'-I']<=(trade['entry_price']-config['sl'])
                            elif config['direction_type'] == 'Dn Side':
                                sl=trade[trade['symbol']+'-I']>=(trade['entry_price']+config['sl'])

                    if trade['symbol'] not in list(self.fractalbreakoutexit.keys()):
                        self.fractalbreakoutexit[trade['symbol']]=False
                
                    if trade['symbol'] not in list(self.fractalbreakoutexitsell.keys()):
                        self.fractalbreakoutexitsell[trade['symbol']]=False
                    Signal=False
                    if config['direction_type'] == 'Up Side':
                        Signal=self.fractalbreakoutexit[trade['symbol']]
                    elif config['direction_type'] == 'Dn Side':
                        Signal=self.fractalbreakoutexitsell[trade['symbol']]
                    #print(trade)
                    if tp1 and trade['lot']==trade['initial_lot']:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### Up side PNL TP1 HIT ### ')
                        #trade['lot']=0
                        
                        #config['position']='out'
                        pnlhalf=trade['pnl']/2
                        config['lot']=config['initiallot']
                        trade1=trade.copy()
                        if trade1['lot']==1:
                            trade1['lot']=1
                        elif trade1['lot']==2:
                            if config['tp_1qty'] in [25 ,75,50]:
                                trade1['lot']=1
                        elif trade1['lot']==3:
                            if config['tp_1qty'] in  [25 ,75,50]:
                                trade1['lot']=1
                        elif trade1['lot']>=4:
                            trade1['lot']=int((config['tp_1qty']/100)*trade1['lot'])
                        if trade['live']:

                            if trade['side']=='BUY':
                                self.mainsplitbuyexit(trade1,config)
                            else:
                                self.mainsplitsellexit(trade1,config)
                            
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        trade['lot']=trade['lot']-trade1['lot']
                        #del trade['_id']
                        trade['pnlhalf']=pnlhalf
                        if trade['lot']==0:
                            trade['status']='close'
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            config['status']='paused'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })

                    elif tp2 :
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ###  Up side PNL TP2 HIT ### ')
                        #trade['lot']=0
                        #return True
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        #del trade['_id']
                             
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':

                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            config['position']='out'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    elif sl :
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### Up side PNL SL HIT ### ')
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']

                        if trade['live']:
                            
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    elif Signal :
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### User Signal HIT ### ')
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']

                        if trade['live']:
                            
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    elif trade['decision']=='exitit':
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### USER EXIT HIT ### ')
                        #trade['lot']=0
                        
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    elif (trade['pnl'] <= (trade['trail_stoploss']*config['lot'])) and trade['trail_stoploss']!=0 and config['trail']==1:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### DAY TRAIL SL HIT ### ')
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']

                        if trade['live']:
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    elif config['status']=='paused':
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### BOT EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    elif config['status']=='closed':
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### BOT EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    
                    elif datetime.datetime.now().time()>datetime.datetime.strptime(config['ExitTime'], '%H:%M').time() and config['Intraday']:

                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### Intraday EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    

                    elif datetime.datetime.now().time()>datetime.datetime.strptime(config['RolloverTime'], '%H:%M').time() and ((str(datetime.date.today())==trade['optionexpiry']) or (str(datetime.date.today())==rollover)):

                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### Option Expiry EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        config['lot']=config['initiallot']
                        if trade['live']:
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            if trade['pnlhalf']!=0:
                                trade['pnl']=trade['pnl']+trade['pnlhalf']
                            config['status']='paused'
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    
                    
                    
                    trade['exittime']=int(datetime.datetime.now().timestamp())
                    #del trade['_id']
                    
                    self.opositions_collection.update_one({'_id':trade['_id'],'entry_id': trade['entry_id']}, {'$set': trade })
                del config['_id']
                if trade['status']=='close':
                    self.strategy_collection.update_one({'botcode': trade['botcode'],'user':trade['user']}, {'$set': config })
                #print('Cycle completed')
        except Exception as e:
            print(f"Error in HFOEXIT: {e}")
    
    def HOEBUYEXIT(self,trade):
        #if trade['side']=='CE':

        try:
            config=trade
            #print(trade)
            #print(' iam noting')
            #print(self.prices)
            trades=list(self.ohedgepositions_collection.find({'botcode':config['botcode'],'status':'open','user':trade['user']}))
            #print(trades)
            if len(trades)==0:
                self.strategy_collection.update_one({'botcode': trade['botcode'],'user':trade['user']}, {'$set': {'position':'out'} })
            for trade in trades:
                if trade is not None:

                    if config['decision']=='exitit':
                        trade['decision']='exitit'
                        config['decision']='intrade'
                    print(trade)
                    print('test')
                    #if 
            
        except Exception as e:
            print(f"Error in HOEBUYEXIT: {e}")


    def PEMA(self,trade):
        #signal-1 for buy -1 for sell
        if self.testmode or ((trade['user'] in self.userloggedin) and (datetime.date.today().weekday() < self.marketdays)):
            try:
                if 'timetowait' not in list(trade.keys()):
                    trade['timetowait']=int(datetime.datetime.now().timestamp())
                exSignal=0
                Signal=0
                symbol=trade['symbol']
                if 'onspot' in list(trade.keys()):
                    symbol=self._symboltransformmonthfut(trade['Expiry'],symbol)
                if trade['status']=='opened':
                    if  len(self.dataframes[symbol]) >0:#.empty:
                        tf='1m'
                        if self.strategyinputs[trade['strategy']]['update']:
                            tf=self.strategyinputs[trade['strategy']]['timeframe']
                        else:
                            tf=trade['timeframe']
                        df=self.dataframes[symbol].iloc[-self.candleswitch[tf]:]
                        df['date']=pd.to_datetime(df['time'],format='%d-%m-%Y %H:%M:%S')#+pd.to_timedelta(1,'minutes')
                        df['dates']=df['date'].dt.date
                        df.set_index('date', inplace = True)
                        if trade['symbol']=='CRUDEOIL':
                            df=df.between_time('8:59', '23:55')
                        else:
                            df=df.between_time('9:14', '15:30')
                        gp = df.groupby('dates')
                        dfList = []
                        for k, res in gp:
                            resampledf = res.resample('{}T'.format(self.timeswitch[tf]), origin='start').agg({'open': 'first', 
                                                           'high': 'max', 
                                                         'low': 'min', 
                                                         'close': 'last','volume':'sum'})
                            resampledf.reset_index(inplace=True)
                            dfList.append(resampledf)
                        df1 = pd.concat(dfList,ignore_index = True)
                        df=df.reset_index()
                        lasttimedate=df1['date'].iloc[-1]+pd.to_timedelta(int(self.timeswitch[tf])-1,'minutes')
                        if lasttimedate==df['date'].iloc[-1]:
                            df1=df1
                        else:
                            df1=df1.iloc[:-1]
                        Signal=0
                        if self.strategyinputs[trade['strategy']]['update']:
                            ema1=TA.EMA(df1,int(self.strategyinputs[trade['strategy']]['r1']))
                            ema2=TA.EMA(df1,int(self.strategyinputs[trade['strategy']]['k1']))
                        else:    
                            ema1=TA.EMA(df1,int(trade['r1']))
                            ema2=TA.EMA(df1,int(trade['k1']))
                        df1['ema1']=ema1
                        df1['ema2']=ema2
                        df1['result']=np.where(df1['ema1']>df1['ema2'],np.where((df1['ema2']<df1['low'])&(df1['low']<df1['ema1'])&(df1['open']<df1['close']),0,2),np.where((df1['ema2']>df1['high'])&(df1['high']>df1['ema1'])&(df1['open']>df1['close']),1,2))

                        conditions = [
                            (df1['ema1'] > df1['ema2']) & (df1['ema2'] < df1['low']) & (df1['low'] < df1['ema1']) & (df1['open'] < df1['close']),
                            (df1['ema1'] < df1['ema2']) & (df1['ema2'] > df1['high']) & (df1['high'] > df1['ema1']) & (df1['open'] > df1['close'])
                        ]
                        choices = [0, 1]
                        df1['result1'] = np.select(conditions, choices, default=2)
                        df1['result1'] = df1['result1'].replace(2, np.nan).fillna(method='ffill').fillna(2)  # Forward fill 2 values

                        trends=list(df1['result1'])#self.ASSALGO(df1,trade['r1'],trade['k1'])
                        trends1=list(df1['result1'])#self.ASSALGO(df1,trade['r2'],trade['k2'])
                        if trade['Newsignal'] :
                            if trends[-trade['candle1']] !=trends[-trade['candle2']]  and  trends1[-trade['candle1']] !=trends1[-trade['candle2']]:
                                if (trends[-trade['candle1']]==0) and (trends1[-trade['candle1']]==0):
                                    Signal=1
                                elif (trends[-trade['candle1']]==1) and (trends1[-trade['candle1']]==1):
                                    Signal=-1

                            if (trends[-trade['candle1']]==0):
                                exSignal=1
                            elif (trends[-trade['candle1']]==1):
                                exSignal=-1
                        elif not trade['Newsignal']:
                            if  (trends[-trade['candle1']] ==trends[-trade['candle2']] and trends1[-trade['candle1']] ==trends1[-trade['candle2']]) or (trends[-trade['candle1']] !=trends[-trade['candle2']]  and  trends1[-trade['candle1']] !=trends1[-trade['candle2']]):
                                if (trends[-trade['candle1']]==0) and (trends1[-trade['candle1']]==0):
                                    Signal=1
                                elif (trends[-trade['candle1']]==1) and (trends1[-trade['candle1']]==1):
                                    Signal=-1
                            if (trends[-trade['candle1']]==0):
                                exSignal=1
                            elif (trends[-trade['candle1']]==1):
                                exSignal=-1
                        else:
                            Signal=0
                            exSignal=0
                trade['decision']='intrade'

                if self.controls[trade['symbol']]['controlmode']:
                    if self.controls[trade['symbol']]['Buytrade'] and (not self.controls[trade['symbol']]['Selltrade']):
                        trade['decision']='intrade'
                        Signal=1
                        exSignal=1
                    elif self.controls[trade['symbol']]['Selltrade'] and (not self.controls[trade['symbol']]['Buytrade']):
                        trade['decision']='intrade'
                        Signal=-1
                        exSignal=-1
                    else:
                        trade['decision']='exitit'
                        Signal=0
                        exSignal=0
                
                if 'onspot' in list(trade.keys()):
                    #print('.nothinds')
                    Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime("15:29", '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                    positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                    if Intraday or positional or self.testmode:
                        if trade['position']=='in':
                            #print('Hello')
                            self.FEXIT(trade,Signal)

                    if  trade['position']=='out' and trade['status']=='opened' and trade['timetowait'] <= int(datetime.datetime.now().timestamp()):
                        Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                        positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                        if Intraday or positional or self.testmode:
                            if Signal==1:
                                print(trade)
                                self.FBUY(trade,"BUY",Signal)
                            elif Signal==-1:
                                print(trade)
                                self.FSELL(trade,"SELL",Signal)

                else:
                    Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime("15:29", '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                    positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                    if Intraday or positional or self.testmode:
                        if trade['position']=='in':
                            #print(trade)
                            if trade['BSmode']:
                                self.OBUYEXIT(trade,Signal,exSignal)
                            else:
                                self.OSELLEXIT(trade,Signal,exSignal)
                        
                    if  trade['position']=='out' and trade['status']=='opened' and trade['timetowait'] <= int(datetime.datetime.now().timestamp()):
                        Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                        positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                        if Intraday or positional or self.testmode:
                            if trade['BSmode']:
                                if Signal==1:
                                    print(trade)
                                    self.OBUY(trade,"CE",Signal)
                                    
                                elif Signal==-1:
                                    print(trade)
                                    self.OBUY(trade,"PE",Signal)
                            else:
                                if Signal==1:
                                    print(trade)
                                    self.OSELL(trade,"PE",Signal)
                                elif Signal==-1:
                                    print(trade)
                                    self.OSELL(trade,"CE",Signal)
            except Exception as e:
                print(f"Error in PEMA: {e}")



    
    def ema1(self,series, period):
        return series.ewm(span=period, adjust=False).mean()

    def rng_size(self,df, qty, n):
        df['diff'] = df['close'].diff().abs()
        df['avrng'] = self.ema1(df['diff'], n)
        wper = (n * 2) - 1
        df['AC'] = self.ema1(df['avrng'], wper) * qty
        return df['AC']


    def rng_filt(self,df, rng_, n):
        r = rng_
        rfilt = np.full(len(df), df['close'].iloc[0])
        for i in range(1, len(df)):
            if df['close'].iloc[i] - r.iloc[i] > rfilt[i-1]:
                rfilt[i] = df['close'].iloc[i] - r.iloc[i]
            elif df['close'].iloc[i] + r.iloc[i] < rfilt[i-1]:
                rfilt[i] = df['close'].iloc[i] + r.iloc[i]
            else:
                rfilt[i] = rfilt[i-1]
        df['rfilt'] = rfilt
        df['hi_band'] = df['rfilt'] + r
        df['lo_band'] = df['rfilt'] - r
        return df
    def RF(self,trade):
        #signal-1 for buy -1 for sell
        if self.testmode or ((trade['user'] in self.userloggedin) and (datetime.date.today().weekday() < self.marketdays)):
            try:

                if 'timetowait' not in list(trade.keys()):
                    trade['timetowait']=int(datetime.datetime.now().timestamp())
                exSignal=0
                Signal=0

                symbol=trade['symbol']
                #print(symbol)
                if 'onspot' in list(trade.keys()):
                    symbol=self._symboltransformmonthfut(trade['Expiry'],symbol)

                #print(symbol)
                #print(trade)
                if trade['status']=='opened':
                    #print(self.dataframes[symbol])
                    #print(self.dataframes)
                    if  len(self.dataframes[symbol]) >0:#.empty:
                        tf='1m'
                        #print('ggggggggggggggggggggggg')
                        #print(self.strategyinputs[trade['strategy']]['update'])
                        #print()
                        
                        #print('stage0')
                        #print(self.strategyinputs)
                        #print(self.strategyinputs[trade['strategy']])
                        if self.strategyinputs[trade['strategy']]['update']:
                            tf=self.strategyinputs[trade['strategy']]['timeframe']
                        else:
                            tf=trade['timeframe']
                        df=self.dataframes[symbol].iloc[-2000:]
                        if trade['position']=='in':
                            dtf=120
                            trades=list(self.opositions_collection.find({'botcode':trade['botcode'],'status':'open','user':trade['user']}))
                            k=trades[0]['time']
                            if 'm' in tf:
                                dtf=int(tf.replace('m',''))
                                dtf=dtf*120
                            elif 'h' in tf:
                                dtf=int(tf.replace('h',''))
                                dtf=dtf*(3600*2)
                            if (trades[0]['time']+dtf) <= int(datetime.datetime.now().timestamp()):
                                if '1m' in tf:
                                    tf='1m'
                                elif '2m' in tf:
                                    tf='1m'
                                elif '3m' in tf:
                                    tf='1m'
                                elif '5m' in tf:
                                    tf='2m'
                                elif '10m' in tf:
                                    tf='5m'
                                elif '15m' in tf:
                                    tf='7m'
                                elif '30m' in tf:
                                    tf='15m'
                                elif '1h' in tf:
                                    tf='30m'
                                
                        
                        
                        


                        df['date']=pd.to_datetime(df['time'],format='%d-%m-%Y %H:%M:%S')#+pd.to_timedelta(1,'minutes')
                        #print(df)
                        df['dates']=df['date'].dt.date
                        df.set_index('date', inplace = True)
                        if trade['symbol']=='CRUDEOIL':
                            df=df.between_time('8:59', '23:55')
                        else:
                            df=df.between_time('9:14', '15:30')

                        gp = df.groupby('dates')
                        dfList = []
                        for k, res in gp:
                            resampledf = res.resample('{}T'.format(self.timeswitch[tf]), origin='start').agg({'open': 'first', 
                                                           'high': 'max', 
                                                         'low': 'min', 
                                                         'close': 'last','volume':'sum'})
                            resampledf.reset_index(inplace=True)
                            #print(resampledf)
                            dfList.append(resampledf)
                        #print(dfList)


                        df1 = pd.concat(dfList,ignore_index = True)
                        #print(dfList)
                        df=df.reset_index()
                        lasttimedate=df1['date'].iloc[-1]+pd.to_timedelta(int(self.timeswitch[tf])-1,'minutes')
                        #print(lasttimedate)
                        if lasttimedate==df['date'].iloc[-1]:
                            df1=df1
                        else:
                            df1=df1.iloc[:-1]
                            #print('candle not as_completed')
                        #print(df1.tail(10))
                        #print(df1)
                        #print('stage1')
                        Signal=0
                        if self.strategyinputs[trade['strategy']]['update']:
                            rng_per = int(self.strategyinputs[trade['strategy']]['r1'])
                            rng_qty = float(self.strategyinputs[trade['strategy']]['k1'])

                        else:    
                            rng_per = int(trade['r1'])
                            rng_qty = float(trade['k1'])


                        
                        # Calculate range size
                        #print(trade)
                        #print(rng_qty,rng_per)
                        #print('stage2')
                        df1['rng_'] = self.rng_size(df1, rng_qty, rng_per)

                        # Apply range filter
                        df1 = self.rng_filt(df1, df1['rng_'], rng_per)

                        # Determine direction conditions
                        # Determine direction conditions
                        df1['fdir'] = 0
                        df1['fdir'] = np.where(df1['rfilt'] > df1['rfilt'].shift(1), 1, df1['fdir'])
                        df1['fdir'] = np.where(df1['rfilt'] < df1['rfilt'].shift(1), -1, df1['fdir'])
                        df1['upward'] = np.where(df1['fdir'] == 1, 1, 0)
                        df1['downward'] = np.where(df1['fdir'] == -1, 1, 0)

                        # Determine trading conditions
                        df1['longCond'] = ((df1['close'] > df1['rfilt']) & (df1['close'] > df1['close'].shift(1)) & (df1['upward'] > 0)) | \
                                          ((df1['close'] > df1['rfilt']) & (df1['close'] < df1['close'].shift(1)) & (df1['upward'] > 0))
                        df1['shortCond'] = ((df1['close'] < df1['rfilt']) & (df1['close'] < df1['close'].shift(1)) & (df1['downward'] > 0)) | \
                                           ((df1['close'] < df1['rfilt']) & (df1['close'] > df1['close'].shift(1)) & (df1['downward'] > 0))

                        # Generate buy (0) and sell (1) signals
                        df1['result'] = np.where(df1['longCond'], 0, np.where(df1['shortCond'], 1, np.nan))
                        df1['result'] = df1['result'].ffill()
                        #print(df1)
                        #print(df1[df1['result']!=df1['result'].shift(1)])

                        trends=list(df1['result'])#self.ASSALGO(df1,trade['r1'],trade['k1'])
                        trends1=list(df1['result'])#self.ASSALGO(df1,trade['r2'],trade['k2'])
                        #print(df1)
                        #print(trade['timeframe'])
                        #print(trends[-100:])
                        #print(trade['symbol'])
                        ##print(trends1)
                        #print(trade['symbol'])
                        
                        #print('stage4')
                        #if True :#datetime.datetime.now().time()>datetime.datetime.strptime(config['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(config['ExitTime'], '%H:%M').time()
                        if trade['Newsignal'] :
                            if trends[-trade['candle1']] !=trends[-trade['candle2']]  and  trends1[-trade['candle1']] !=trends1[-trade['candle2']]:
                                if (trends[-trade['candle1']]==0) and (trends1[-trade['candle1']]==0):
                                    Signal=1
                                elif (trends[-trade['candle1']]==1) and (trends1[-trade['candle1']]==1):
                                    Signal=-1

                            if (trends[-trade['candle1']]==0):
                                exSignal=1
                            elif (trends[-trade['candle1']]==1):
                                exSignal=-1
                        elif not trade['Newsignal']:
                            if  (trends[-trade['candle1']] ==trends[-trade['candle2']] and trends1[-trade['candle1']] ==trends1[-trade['candle2']]) or (trends[-trade['candle1']] !=trends[-trade['candle2']]  and  trends1[-trade['candle1']] !=trends1[-trade['candle2']]):
                                if (trends[-trade['candle1']]==0) and (trends1[-trade['candle1']]==0):
                                    Signal=1
                                elif (trends[-trade['candle1']]==1) and (trends1[-trade['candle1']]==1):
                                    Signal=-1
                            if (trends[-trade['candle1']]==0):
                                exSignal=1
                            elif (trends[-trade['candle1']]==1):
                                exSignal=-1
                        else:
                            Signal=0
                            exSignal=0

                #print('stage5')
                trade['decision']='intrade'
                if self.controls[trade['symbol']]['controlmode']:
                    if self.controls[trade['symbol']]['Buytrade'] and (not self.controls[trade['symbol']]['Selltrade']):
                        trade['decision']='intrade'
                        Signal=1
                        exSignal=1
                    elif self.controls[trade['symbol']]['Selltrade'] and (not self.controls[trade['symbol']]['Buytrade']):
                        trade['decision']='intrade'
                        Signal=-1
                        exSignal=-1
                    else:
                        trade['decision']='exitit'
                        Signal=0
                        exSignal=0
                
                if 'onspot' in list(trade.keys()):
                    #print('.nothinds')
                    Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime("15:29", '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                    positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                    if Intraday or positional or self.testmode:
                        if trade['position']=='in':
                            #print('Hello')
                            self.FEXIT(trade,Signal)

                    if  trade['position']=='out' and trade['status']=='opened' and trade['timetowait'] <= int(datetime.datetime.now().timestamp()):
                        Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                        positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                        if Intraday or positional or self.testmode:
                            if Signal==1:
                                print(trade)
                                self.FBUY(trade,"BUY",Signal)
                            elif Signal==-1:
                                print(trade)
                                self.FSELL(trade,"SELL",Signal)

                else:
                    Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime("15:29", '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                    positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                    if Intraday or positional or self.testmode:
                        if trade['position']=='in':
                            #print(trade)
                            if trade['BSmode']:
                                self.OBUYEXIT(trade,Signal,exSignal)
                                #self.strategy_collection.update_one({'botname': trade['botname']}, {'$set': {'position':'out'} })
                            else:
                                self.OSELLEXIT(trade,Signal,exSignal)
                        
                    if  trade['position']=='out' and trade['status']=='opened' and trade['timetowait'] <= int(datetime.datetime.now().timestamp()):
                        #print(trade)
                        Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                        positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                        if Intraday or positional or self.testmode:
                            if trade['BSmode']:
                                if Signal==1:
                                    print(trade)
                                    self.OBUY(trade,"CE",Signal)
                                    
                                elif Signal==-1:
                                    print(trade)
                                    self.OBUY(trade,"PE",Signal)
                                    #self.strategy_collection.update_one({'botname': trade['botname']}, {'$set': {'position':'in'} })
                            else:
                                if Signal==1:
                                    print(trade)
                                    self.OSELL(trade,"PE",Signal)
                                    #self.strategy_collection.update_one({'botname': trade['botname']}, {'$set': {'position':'in'} })
                                elif Signal==-1:
                                    print(trade)
                                    self.OSELL(trade,"CE",Signal)
                                    #self.strategy_collection.update_one({'botname': trade['botname']}, {'$set': {'position':'in'} })
                    
            
            except Exception as e:
                print(f"Error in RF: {e}")
    def UTBOT(self,trade):
        #signal-1 for buy -1 for sell
        if self.testmode or ((trade['user'] in self.userloggedin) and (datetime.date.today().weekday() < self.marketdays)):
            try:
                if 'timetowait' not in list(trade.keys()):
                    trade['timetowait']=int(datetime.datetime.now().timestamp())

                symbol=trade['symbol']
                #print(symbol)
                if 'onspot' in list(trade.keys()):
                    symbol=self._symboltransformmonthfut(trade['Expiry'],symbol)
                    #print(symbol)
                Signal=0
                exSignal=0
                if trade['status']=='opened':
                    if  len(self.dataframes[symbol]) >0:#.empty:
                        tf='1m'
                        if self.strategyinputs[trade['strategy']]['update']:
                            tf=self.strategyinputs[trade['strategy']]['timeframe']
                        else:
                            tf=trade['timeframe']
                        df=self.dataframes[symbol].iloc[-self.candleswitch[tf]:]

                        df['date']=pd.to_datetime(df['time'],format='%d-%m-%Y %H:%M:%S')#+pd.to_timedelta(1,'minutes')
                        df['dates']=df['date'].dt.date
                        df.set_index('date', inplace = True)
                        if trade['symbol']=='CRUDEOIL':
                            df=df.between_time('8:59', '23:55')
                        else:
                            df=df.between_time('9:14', '15:30')

                        gp = df.groupby('dates')
                        dfList = []
                        tf='1m'
                        if self.strategyinputs[trade['strategy']]['update']:
                            tf=self.strategyinputs[trade['strategy']]['timeframe']
                        else:
                            tf=trade['timeframe']
                        for k, res in gp:
                            resampledf = res.resample('{}T'.format(self.timeswitch[tf]), origin='start').agg({'open': 'first', 
                                                           'high': 'max', 
                                                         'low': 'min', 
                                                         'close': 'last','volume':'sum'})
                            resampledf.reset_index(inplace=True)
                            #print(resampledf)
                            dfList.append(resampledf)
                        #print(dfList)

                        df1 = pd.concat(dfList,ignore_index = True)
                        #print(dfList)
                        df=df.reset_index()
                        lasttimedate=df1['date'].iloc[-1]+pd.to_timedelta(int(self.timeswitch[tf])-1,'minutes')
                        #print(lasttimedate)
                        if lasttimedate==df['date'].iloc[-1]:
                            df1=df1
                        else:
                            df1=df1.iloc[:-1]
                        Signal=0
                        if self.strategyinputs[trade['strategy']]['update']:
                            trends=self.utbot(df1,int(self.strategyinputs[trade['strategy']]['r1']),int(self.strategyinputs[trade['strategy']]['r1']))
                        else:    
                            trends=self.utbot(df1,int(trade['r1']),int(trade['k1']))
                        #trends=self.utbot(df1,trade['r1'],trade['k1'])
                        exSignal=0
                        if trade['Newsignal'] :
                            if trends[-trade['candle1']] !=trends[-trade['candle2']]:
                                if (trends[-trade['candle1']]==0):
                                    Signal=1
                                elif (trends[-trade['candle1']]==1):
                                    Signal=-1
                            if (trends[-trade['candle1']]==0):
                                exSignal=1
                            elif (trends[-trade['candle1']]==1):
                                exSignal=-1
                        elif not trade['Newsignal'] :
                            if  (trends[-trade['candle1']] ==trends[-trade['candle2']] ) or (trends[-trade['candle1']] !=trends[-trade['candle2']]):
                                if (trends[-trade['candle1']]==0) :
                                    Signal=1
                                elif (trends[-trade['candle1']]==1):
                                    Signal=-1
                            if (trends[-trade['candle1']]==0):
                                exSignal=1
                            elif (trends[-trade['candle1']]==1):
                                exSignal=-1
                        else:
                            Signal=0
                            exSignal=0
                trade['decision']='intrade'
                if self.controls[trade['symbol']]['controlmode']:
                    if self.controls[trade['symbol']]['Buytrade'] and (not self.controls[trade['symbol']]['Selltrade']):
                        trade['decision']='intrade'
                        Signal=1
                        exSignal=1
                    elif self.controls[trade['symbol']]['Selltrade'] and (not self.controls[trade['symbol']]['Buytrade']):
                        trade['decision']='intrade'
                        Signal=-1
                        exSignal=-1
                    else:
                        trade['decision']='exitit'
                        Signal=0
                        exSignal=0
                    
                if 'onspot' in list(trade.keys()):
                    Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime("15:29", '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                    positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                    if Intraday or positional or self.testmode:
                        if trade['position']=='in':
                            self.FEXIT(trade,Signal)
                    if  trade['position']=='out' and trade['status']=='opened' and trade['timetowait'] <= int(datetime.datetime.now().timestamp()):
                        Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                        positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                        if Intraday or positional or self.testmode:
                            if Signal==1:
                                print(trade)
                                self.FBUY(trade,"BUY",Signal)
                            elif Signal==-1:
                                print(trade)
                                self.FSELL(trade,"SELL",Signal)
                else:
                    Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime("15:29", '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                    positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                    if Intraday or positional or self.testmode :
                        if trade['position']=='in':
                            if trade['BSmode']:
                                self.OBUYEXIT(trade,Signal,exSignal)
                            else:
                                self.OSELLEXIT(trade,Signal,exSignal)
                    
                    if  trade['position']=='out' and trade['status']=='opened' and trade['timetowait'] <= int(datetime.datetime.now().timestamp()):
                        #print(trade)
                        Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                        positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                        if Intraday or positional or self.testmode:
                            if trade['BSmode']:
                                if Signal==1:
                                    print(trade)
                                    self.OBUY(trade,"CE",Signal)
                                    
                                elif Signal==-1:
                                    print(trade)
                                    self.OBUY(trade,"PE",Signal)
                                    #self.strategy_collection.update_one({'botname': trade['botname']}, {'$set': {'position':'in'} })
                            else:
                                if Signal==1:
                                    print(trade)
                                    self.OSELL(trade,"PE",Signal)
                                    #self.strategy_collection.update_one({'botname': trade['botname']}, {'$set': {'position':'in'} })
                                elif Signal==-1:
                                    print(trade)
                                    self.OSELL(trade,"CE",Signal)
            except Exception as e:
                print(f"Error in UTBOT: {e}")

    def SSALGO(self,trade):
        #signal-1 for buy -1 for sell
        if self.testmode or ((trade['user'] in self.userloggedin) and (datetime.date.today().weekday() < self.marketdays)):
            try:
                if 'timetowait' not in list(trade.keys()):
                    trade['timetowait']=int(datetime.datetime.now().timestamp())

                symbol=trade['symbol']
                Signal=0
                exSignal=0
                if 'onspot' in list(trade.keys()):
                    symbol=self._symboltransformmonthfut(trade['Expiry'],symbol)
                if trade['status']=='opened':
                    if  len(self.dataframes[symbol]) >0:#.empty:
                        tf='1m'
                        if self.strategyinputs[trade['strategy']]['update']:
                            tf=self.strategyinputs[trade['strategy']]['timeframe']
                        else:
                            tf=trade['timeframe']
                        df=self.dataframes[symbol].iloc[-self.candleswitch[tf]:]
                        df['date']=pd.to_datetime(df['time'],format='%d-%m-%Y %H:%M:%S')#+pd.to_timedelta(1,'minutes')
                        df['dates']=df['date'].dt.date
                        df.set_index('date', inplace = True)
                        if trade['symbol']=='CRUDEOIL':
                            df=df.between_time('8:59', '23:55')
                        else:
                            df=df.between_time('9:14', '15:30')

                        gp = df.groupby('dates')
                        dfList = []
                        
                        for k, res in gp:
                            resampledf = res.resample('{}T'.format(self.timeswitch[tf]), origin='start').agg({'open': 'first', 
                                                           'high': 'max', 
                                                         'low': 'min', 
                                                         'close': 'last','volume':'sum'})
                            resampledf.reset_index(inplace=True)
                            #print(resampledf)
                            dfList.append(resampledf)
                        #print(dfList)

                        df1 = pd.concat(dfList,ignore_index = True)
                        #print(dfList)
                        df=df.reset_index()
                        lasttimedate=df1['date'].iloc[-1]+pd.to_timedelta(int(self.timeswitch[tf])-1,'minutes')
                        #print(lasttimedate)
                        if lasttimedate==df['date'].iloc[-1]:
                            df1=df1
                        else:
                            df1=df1.iloc[:-1]
                            #print('candle not as_completed')
                        #print(df1.tail(10))
                        Signal=0
                        if self.strategyinputs[trade['strategy']]['update']:
                            trends=self.ASSALGO(df1,int(self.strategyinputs[trade['strategy']]['r1']),int(self.strategyinputs[trade['strategy']]['r1']))
                            trends1=self.ASSALGO(df1,int(self.strategyinputs[trade['strategy']]['r2']),int(self.strategyinputs[trade['strategy']]['r2']))
                        else:    
                            #trends=self.utbot(df1,trade['r1'],trade['k1'])
                            trends=self.ASSALGO(df1,trade['r1'],trade['k1'])
                            trends1=self.ASSALGO(df1,trade['r2'],trade['k2'])
                        #print(trade['timeframe'])
                        #print(trends)
                        #print(trends1)
                        exSignal=0
                        #if True :#datetime.datetime.now().time()>datetime.datetime.strptime(config['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(config['ExitTime'], '%H:%M').time()
                        if trade['Newsignal'] :
                            if trends[-trade['candle1']] !=trends[-trade['candle2']]  and  trends1[-trade['candle1']] !=trends1[-trade['candle2']]:
                                if (trends[-trade['candle1']]==0) and (trends1[-trade['candle1']]==0):
                                    Signal=1
                                elif (trends[-trade['candle1']]==1) and (trends1[-trade['candle1']]==1):
                                    Signal=-1

                            if (trends[-trade['candle1']]==0):
                                exSignal=1
                            elif (trends[-trade['candle1']]==1):
                                exSignal=-1
                        elif not trade['Newsignal'] :
                            if  (trends[-trade['candle1']] ==trends[-trade['candle2']] and trends1[-trade['candle1']] ==trends1[-trade['candle2']]) or (trends[-trade['candle1']] !=trends[-trade['candle2']]  and  trends1[-trade['candle1']] !=trends1[-trade['candle2']]):
                                if (trends[-trade['candle1']]==0) and (trends1[-trade['candle1']]==0):
                                    Signal=1
                                elif (trends[-trade['candle1']]==1) and (trends1[-trade['candle1']]==1):
                                    Signal=-1
                            if (trends[-trade['candle1']]==0):
                                exSignal=1
                            elif (trends[-trade['candle1']]==1):
                                exSignal=-1
                        else:
                            Signal=0
                            exSignal=0
                trade['decision']='intrade'
                if self.controls[trade['symbol']]['controlmode']:
                    if self.controls[trade['symbol']]['Buytrade'] and (not self.controls[trade['symbol']]['Selltrade']):
                        trade['decision']='intrade'
                        Signal=1
                        exSignal=1
                    elif self.controls[trade['symbol']]['Selltrade'] and (not self.controls[trade['symbol']]['Buytrade']):
                        trade['decision']='intrade'
                        Signal=-1
                        exSignal=-1
                    else:
                        trade['decision']='exitit'
                        Signal=0
                        exSignal=0
                
                if 'onspot' in list(trade.keys()):
                    #print('.nothinds')
                    Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime("15:29", '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                    positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                    if Intraday or positional or self.testmode:
                        if trade['position']=='in':
                            #print('Hello')
                            self.FEXIT(trade,Signal)

                    if  trade['position']=='out' and trade['status']=='opened' and trade['timetowait'] <= int(datetime.datetime.now().timestamp()):
                        Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                        positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                        if Intraday or positional or self.testmode:
                            if Signal==1:
                                print(trade)
                                self.FBUY(trade,"BUY",Signal)
                            elif Signal==-1:
                                print(trade)
                                self.FSELL(trade,"SELL",Signal)

                else:
                    Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime("15:29", '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                    positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                    if Intraday or positional or self.testmode :
                        if trade['position']=='in':
                            #print(trade)
                            if trade['BSmode']:
                                self.OBUYEXIT(trade,Signal,exSignal)
                                #self.strategy_collection.update_one({'botname': trade['botname']}, {'$set': {'position':'out'} })
                            else:
                                self.OSELLEXIT(trade,Signal,exSignal)
                    
                    if  trade['position']=='out' and trade['status']=='opened' and trade['timetowait'] <= int(datetime.datetime.now().timestamp()):
                        #print(trade)
                        Intraday= (datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                        positional=(datetime.datetime.now().time()>datetime.datetime.strptime(trade['StartTime'], '%H:%M').time() and datetime.datetime.now().time()<datetime.datetime.strptime(trade['ExitTime'], '%H:%M').time()) and not trade['Intraday'] and (datetime.date.today().weekday() < self.marketdays)
                        if Intraday or positional or self.testmode:
                            if trade['BSmode']:
                                if Signal==1:
                                    print(trade)
                                    self.OBUY(trade,"CE",Signal)
                                    
                                elif Signal==-1:
                                    print(trade)
                                    self.OBUY(trade,"PE",Signal)
                                    #self.strategy_collection.update_one({'botname': trade['botname']}, {'$set': {'position':'in'} })
                            else:
                                if Signal==1:
                                    print(trade)
                                    self.OSELL(trade,"PE",Signal)
                                    #self.strategy_collection.update_one({'botname': trade['botname']}, {'$set': {'position':'in'} })
                                elif Signal==-1:
                                    print(trade)
                                    self.OSELL(trade,"CE",Signal)
                                    #self.strategy_collection.update_one({'botname': trade['botname']}, {'$set': {'position':'in'} })
                    
            
            except Exception as e:
                print(f"Error in SSALGO: {e}")

    def FBUY(self,trade,OTYPE,Signal):
        try:
            print('hellow namaste')
            
            option,optionlot,optionexpiry,optiontoken=self.MainFutureSelect(trade['symbol'],trade['Expiry'])
            print( option,optionlot,optionexpiry)
            rollover1=datetime.datetime.strptime(str(optionexpiry)+' '+str(trade['RolloverTime']), "%Y-%m-%d %H:%M")
            if (datetime.datetime.now()+datetime.timedelta(days=trade['DaysHead']))>=rollover1:
                
                if 'Current Month' in trade['Expiry']:
                    trade['Expiry']='Next Month'

                #option,optionlot,optionexpiry=self.MainOptionSelect(trade['symbol'],OTYPE, trade['strike'],trade['Expiry']) 
                option,optionlot,optionexpiry,optiontoken=self.MainFutureSelect(trade['symbol'],trade['Expiry'])            
            trade['option']=option
            
            # Checkpoint 5: Determining Exchange
            exch = 'NFO' if trade['symbol'] not in self.Mcxlist else 'MCX'
            print(f"Determined exchange: {exch}")
            z=self.broker_collection.find_one({'user':trade['user']})
            if z['selectedbroker']=='aliceblue':
                instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['option'])


                if type(instrument)==dict:
                    
                    self.add_symbol_to_websocket(str(option))
                    ftok=exch+'|'+str(int(optiontoken))
                    self.add_to_websocket(ftok)
                    instrument = Instrument(exchange=exch, token=int(optiontoken), symbol=trade['symbol'], name=str(option), expiry='', lot_size=int(optionlot))
                    print(instrument)

            symbol=self._symboltransformmonthfut(trade['Expiry'],trade['symbol'])
            if 'Expiry1' in list(trade.keys()):
                symbol=self._symboltransformmonthfut(trade['Expiry1'],trade['symbol'])
            #self.add_symbol_to_websocket(option)
            #print(self.prices)
            pricesss=0
            if option in list(self.prices.keys()):
                pricesss=float(self.prices[option])
            elif option in list(self.sprices.keys()):
                pricesss=float(self.sprices[option])
            else:
                pricesss=float(self.prices[symbol])
            
            if trade['live']:
                lot=trade['lot']
                if lot>20:
                    totalquant=[trade['slicing']]*int(lot/trade['slicing'])
                    if (lot%trade['slicing'])>0 :
                        totalquant.append(lot%trade['slicing'])
                    for quant in totalquant:
                        #place_trade('NFO',trade['EntryOption'], quant, 'sell')
                        z=self.broker_collection.find_one({'user':trade['user']})
                        if z['selectedbroker']=='shoonya':
                            ret = self.shoonya[trade['user']].place_order(buy_or_sell='B', product_type='M',
                                exchange=exch, tradingsymbol=trade['optionname'], 
                                quantity=int(optionlot)*int(quant), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                retention='DAY', remarks='my_order_001')
                        elif z['selectedbroker']=='aliceblue':
                            instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, option)
                            ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Buy ,
                                         instrument = instrument,
                                         quantity = int(optionlot)*int(quant),
                                         order_type = OrderType.Market,
                                         product_type =ProductType.Delivery,
                                         price = 0.0,
                                         trigger_price = None,
                                         stop_loss = None,
                                         square_off = None,
                                         trailing_sl = None,
                                         is_amo = False,
                                         order_tag='order1')
                        
                        

                else:
                    #place_trade('NFO',trade['EntryOption'], trade['Lot'], 'sell')

                    z=self.broker_collection.find_one({'user':trade['user']})
                    if z['selectedbroker']=='shoonya':
                        ret = self.shoonya[trade['user']].place_order(buy_or_sell='B', product_type='M',
                            exchange=exch, tradingsymbol=option, 
                            quantity=int(optionlot)*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                            retention='DAY', remarks='my_order_001')
                    elif z['selectedbroker']=='aliceblue':
                        instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, option)
                        ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Buy ,
                                     instrument = instrument,
                                     quantity = int(optionlot)*int(trade['lot']),
                                     order_type = OrderType.Market,
                                     product_type =ProductType.Delivery,
                                     price = 0.0,
                                     trigger_price = None,
                                     stop_loss = None,
                                     square_off = None,
                                     trailing_sl = None,
                                     is_amo = False,
                                     order_tag='order1')
                    
                print(ret)
            #print('i am goee')
            
            pos={'user':str(trade['user']),'botname':trade['botname'],'time':int(datetime.datetime.now().timestamp()),'symbol':symbol,'entry_price':float(pricesss)
            ,'side':OTYPE,'status':"open",'pnl':0,'lot':trade['lot'],'initial_lot':trade['lot'],
            'optionentry':float(pricesss),'optionexit':float(pricesss),'optionlot':int(optionlot),'optionexpiry':str(optionexpiry),
            'optionname':str(option), 'pnlhalf':0,"decision":"intrade",'BSmode':True,'entrycond':Signal,'exitcond':self.oppocond(Signal),'entry_id':int(datetime.datetime.now().timestamp()),'live':trade['live'],
            'exch':exch,'current_price':float(pricesss),'botcode':trade['botcode'],'optiontoken':int(optiontoken),'trail_stoploss':0,'futureprice':float(pricesss)}
            #print(pos)
            self.opositions_collection.insert_one(pos)
            self.strategy_collection.update_one({'botcode': trade['botcode']}, {'$set': {'position':'in'} })
        except Exception as e:
            print(f"Error in FBUY: {e}")
    def FHFBUY(self,trade,OTYPE,Signal,temp):
        try:
            print('hellow namaste')
            
            option,optionlot,optionexpiry,optiontoken=self.MainFutureSelect(trade['symbol'],temp['expiry'])
            print( option,optionlot,optionexpiry)
            rollover1=datetime.datetime.strptime(str(optionexpiry)+' '+str(trade['RolloverTime']), "%Y-%m-%d %H:%M")
            if (datetime.datetime.now()+datetime.timedelta(days=trade['DaysHead']))>=rollover1:
                
                if 'Current Month' in temp['expiry']:
                    temp['expiry']='Next Month'

                #option,optionlot,optionexpiry=self.MainOptionSelect(trade['symbol'],OTYPE, trade['strike'],trade['Expiry']) 
                option,optionlot,optionexpiry,optiontoken=self.MainFutureSelect(trade['symbol'],temp['expiry'])            
            trade['option']=option
            
            # Checkpoint 5: Determining Exchange
            exch = 'NFO' if trade['symbol'] not in self.Mcxlist else 'MCX'
            print(f"Determined exchange: {exch}")
            z=self.broker_collection.find_one({'user':trade['user']})
            if z['selectedbroker']=='aliceblue':
                instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['option'])


                if type(instrument)==dict:
                    
                    self.add_symbol_to_websocket(str(option))
                    ftok=exch+'|'+str(int(optiontoken))
                    self.add_to_websocket(ftok)
                    instrument = Instrument(exchange=exch, token=int(optiontoken), symbol=trade['symbol'], name=str(option), expiry='', lot_size=int(optionlot))
                    print(instrument)

            symbol=self._symboltransformmonthfut(temp['expiry'],trade['symbol'])
            if 'Expiry1' in list(trade.keys()):
                symbol=self._symboltransformmonthfut(temp['expiry'],trade['symbol'])
            #self.add_symbol_to_websocket(option)
            #print(self.prices)
            pricesss=0
            if option in list(self.prices.keys()):
                pricesss=float(self.prices[option])
            elif option in list(self.sprices.keys()):
                pricesss=float(self.sprices[option])
            else:
                pricesss=float(self.prices[symbol])
            
            if trade['live']:
                lot=temp['lot']
                if lot>20:
                    totalquant=[trade['slicing']]*int(lot/trade['slicing'])
                    if (lot%trade['slicing'])>0 :
                        totalquant.append(lot%trade['slicing'])
                    for quant in totalquant:
                        #place_trade('NFO',trade['EntryOption'], quant, 'sell')
                        z=self.broker_collection.find_one({'user':trade['user']})
                        if z['selectedbroker']=='shoonya':
                            ret = self.shoonya[trade['user']].place_order(buy_or_sell='B', product_type='M',
                                exchange=exch, tradingsymbol=trade['optionname'], 
                                quantity=int(optionlot)*int(quant), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                retention='DAY', remarks='my_order_001')
                        elif z['selectedbroker']=='aliceblue':
                            instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, option)
                            ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Buy ,
                                         instrument = instrument,
                                         quantity = int(optionlot)*int(quant),
                                         order_type = OrderType.Market,
                                         product_type =ProductType.Delivery,
                                         price = 0.0,
                                         trigger_price = None,
                                         stop_loss = None,
                                         square_off = None,
                                         trailing_sl = None,
                                         is_amo = False,
                                         order_tag='order1')
                        
                        

                else:
                    #place_trade('NFO',trade['EntryOption'], trade['Lot'], 'sell')

                    z=self.broker_collection.find_one({'user':trade['user']})
                    if z['selectedbroker']=='shoonya':
                        ret = self.shoonya[trade['user']].place_order(buy_or_sell='B', product_type='M',
                            exchange=exch, tradingsymbol=option, 
                            quantity=int(optionlot)*int(temp['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                            retention='DAY', remarks='my_order_001')
                    elif z['selectedbroker']=='aliceblue':
                        instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, option)
                        ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Buy ,
                                     instrument = instrument,
                                     quantity = int(optionlot)*int(temp['lot']),
                                     order_type = OrderType.Market,
                                     product_type =ProductType.Delivery,
                                     price = 0.0,
                                     trigger_price = None,
                                     stop_loss = None,
                                     square_off = None,
                                     trailing_sl = None,
                                     is_amo = False,
                                     order_tag='order1')
                    
                print(ret)
            #print('i am goee')
            
            pos={'user':str(trade['user']),'botname':trade['botname'],'time':int(datetime.datetime.now().timestamp()),'symbol':symbol,'entry_price':float(pricesss)
            ,'side':OTYPE,'status':"open",'pnl':0,'lot':temp['lot'],'initial_lot':temp['lot'],
            'optionentry':float(pricesss),'optionexit':float(pricesss),'optionlot':int(optionlot),'optionexpiry':str(optionexpiry),
            'optionname':str(option), 'pnlhalf':0,"decision":"intrade",'BSmode':True,'entrycond':Signal,'exitcond':self.oppocond(Signal),'entry_id':int(datetime.datetime.now().timestamp()),'live':trade['live'],
            'exch':exch,'current_price':float(pricesss),'botcode':trade['botcode'],'optiontoken':int(optiontoken),'trail_stoploss':0,'futureprice':float(pricesss)}
            #print(pos)
            self.opositions_collection.insert_one(pos)
            self.strategy_collection.update_one({'botcode': trade['botcode']}, {'$set': {'position':'in'} })
        except Exception as e:
            print(f"Error in FHFBUY: {e}")
    
         
    def FHFSELL(self,trade,OTYPE,Signal,temp):
        try:
            
            option,optionlot,optionexpiry,optiontoken=self.MainFutureSelect(trade['symbol'],temp['expiry'])
            #print( option,optionlot,optionexpiry)
            rollover1=datetime.datetime.strptime(str(optionexpiry)+' '+str(trade['RolloverTime']), "%Y-%m-%d %H:%M")
            if (datetime.datetime.now()+datetime.timedelta(days=trade['DaysHead']))>=rollover1:
                
                if 'Current Month' in temp['expiry']:
                    temp['expiry']='Next Month'

                #option,optionlot,optionexpiry=self.MainOptionSelect(trade['symbol'],OTYPE, trade['strike'],trade['Expiry']) 
                option,optionlot,optionexpiry,optiontoken=self.MainFutureSelect(trade['symbol'],temp['Expiry'])            

            symbol=self._symboltransformmonthfut(temp['expiry'],trade['symbol'])
            if 'Expiry1' in list(trade.keys()):
                symbol=self._symboltransformmonthfut(temp['Expiry1'],trade['symbol'])
            #self.add_symbol_to_websocket(option)
            #print(self.prices)
            trade['option']=option
            
            # Checkpoint 5: Determining Exchange
            exch = 'NFO' if trade['symbol'] not in self.Mcxlist else 'MCX'
            print(f"Determined exchange: {exch}")
            z=self.broker_collection.find_one({'user':trade['user']})
            if z['selectedbroker']=='aliceblue':
                instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['option'])


                if type(instrument)==dict:
                    
                    self.add_symbol_to_websocket(str(option))
                    ftok=exch+'|'+str(int(optiontoken))
                    self.add_to_websocket(ftok)
                    instrument = Instrument(exchange=exch, token=int(optiontoken), symbol=trade['symbol'], name=str(option), expiry='', lot_size=int(optionlot))
                    print(instrument)

            if trade['live']:
                lot=temp['lot']
                if lot>20:
                    totalquant=[trade['slicing']]*int(lot/trade['slicing'])
                    if (lot%trade['slicing'])>0 :
                        totalquant.append(lot%trade['slicing'])
                    for quant in totalquant:
                        #place_trade('NFO',trade['EntryOption'], quant, 'sell')
                        z=self.broker_collection.find_one({'user':trade['user']})
                        if z['selectedbroker']=='shoonya':
                            ret = self.shoonya[trade['user']].place_order(buy_or_sell='S', product_type='M',
                                exchange=exch, tradingsymbol=option, 
                                quantity=int(optionlot)*int(quant), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                retention='DAY', remarks='my_order_001')
                        elif z['selectedbroker']=='aliceblue':
                            instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, option)
                            ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Sell ,
                                         instrument = instrument,
                                         quantity = int(optionlot)*int(quant),
                                         order_type = OrderType.Market,
                                         product_type =ProductType.Delivery,
                                         price = 0.0,
                                         trigger_price = None,
                                         stop_loss = None,
                                         square_off = None,
                                         trailing_sl = None,
                                         is_amo = False,
                                         order_tag='order1')

                else:
                    #place_trade('NFO',trade['EntryOption'], trade['Lot'], 'sell')

                    z=self.broker_collection.find_one({'user':trade['user']})
                    if z['selectedbroker']=='shoonya':
                        ret = self.shoonya[trade['user']].place_order(buy_or_sell='S', product_type='M',
                            exchange=exch, tradingsymbol=option, 
                            quantity=int(optionlot)*int(temp['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                            retention='DAY', remarks='my_order_001')
                    elif z['selectedbroker']=='aliceblue':
                        instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, option)
                        ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Sell ,
                                     instrument = instrument,
                                     quantity = int(optionlot)*int(temp['lot']),
                                     order_type = OrderType.Market,
                                     product_type =ProductType.Delivery,
                                     price = 0.0,
                                     trigger_price = None,
                                     stop_loss = None,
                                     square_off = None,
                                     trailing_sl = None,
                                     is_amo = False,
                                     order_tag='order1')
                    
                print(ret)
            #print('i am goee')
            pricesss=0
            if option in list(self.prices.keys()):
                pricesss=float(self.prices[option])
            elif option in list(self.sprices.keys()):
                pricesss=float(self.sprices[option])
            else:
                pricesss=float(self.prices[symbol])
            pos={'user':str(trade['user']),'botname':trade['botname'],'time':int(datetime.datetime.now().timestamp()),'symbol':symbol,'entry_price':float(pricesss)
            ,'side':OTYPE,'status':"open",'pnl':0,'lot':temp['lot'],'initial_lot':temp['lot'],
            'optionentry':float(pricesss),'optionexit':float(pricesss),'optionlot':int(optionlot),'optionexpiry':str(optionexpiry),
            'optionname':str(option), 'pnlhalf':0,"decision":"intrade",'BSmode':False,'entrycond':Signal,'exitcond':self.oppocond(Signal),'entry_id':int(datetime.datetime.now().timestamp()),'live':trade['live'],
            'exch':exch,'current_price':float(pricesss),'botcode':trade['botcode'],'optiontoken':int(optiontoken),'trail_stoploss':0,'futureprice':float(pricesss)}
            #print(pos)
            return pos
        except Exception as e:
            print(f"Error in FHFSELL: {e}")

        
            
    def FSELL(self,trade,OTYPE,Signal):
        try:
            
            option,optionlot,optionexpiry,optiontoken=self.MainFutureSelect(trade['symbol'],trade['Expiry'])
            #print( option,optionlot,optionexpiry)
            rollover1=datetime.datetime.strptime(str(optionexpiry)+' '+str(trade['RolloverTime']), "%Y-%m-%d %H:%M")
            if (datetime.datetime.now()+datetime.timedelta(days=trade['DaysHead']))>=rollover1:
                
                if 'Current Month' in trade['Expiry']:
                    trade['Expiry']='Next Month'

                #option,optionlot,optionexpiry=self.MainOptionSelect(trade['symbol'],OTYPE, trade['strike'],trade['Expiry']) 
                option,optionlot,optionexpiry,optiontoken=self.MainFutureSelect(trade['symbol'],trade['Expiry'])            

            symbol=self._symboltransformmonthfut(trade['Expiry'],trade['symbol'])
            if 'Expiry1' in list(trade.keys()):
                symbol=self._symboltransformmonthfut(trade['Expiry1'],trade['symbol'])
            #self.add_symbol_to_websocket(option)
            #print(self.prices)
            trade['option']=option
            
            # Checkpoint 5: Determining Exchange
            exch = 'NFO' if trade['symbol'] not in self.Mcxlist else 'MCX'
            print(f"Determined exchange: {exch}")
            z=self.broker_collection.find_one({'user':trade['user']})
            if z['selectedbroker']=='aliceblue':
                instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['option'])


                if type(instrument)==dict:
                    
                    self.add_symbol_to_websocket(str(option))
                    ftok=exch+'|'+str(int(optiontoken))
                    self.add_to_websocket(ftok)
                    instrument = Instrument(exchange=exch, token=int(optiontoken), symbol=trade['symbol'], name=str(option), expiry='', lot_size=int(optionlot))
                    print(instrument)

            if trade['live']:
                lot=trade['lot']
                if lot>20:
                    totalquant=[trade['slicing']]*int(lot/trade['slicing'])
                    if (lot%trade['slicing'])>0 :
                        totalquant.append(lot%trade['slicing'])
                    for quant in totalquant:
                        #place_trade('NFO',trade['EntryOption'], quant, 'sell')
                        z=self.broker_collection.find_one({'user':trade['user']})
                        if z['selectedbroker']=='shoonya':
                            ret = self.shoonya[trade['user']].place_order(buy_or_sell='S', product_type='M',
                                exchange=exch, tradingsymbol=option, 
                                quantity=int(optionlot)*int(quant), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                retention='DAY', remarks='my_order_001')
                        elif z['selectedbroker']=='aliceblue':
                            instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, option)
                            ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Sell ,
                                         instrument = instrument,
                                         quantity = int(optionlot)*int(quant),
                                         order_type = OrderType.Market,
                                         product_type =ProductType.Delivery,
                                         price = 0.0,
                                         trigger_price = None,
                                         stop_loss = None,
                                         square_off = None,
                                         trailing_sl = None,
                                         is_amo = False,
                                         order_tag='order1')
                        
                        

                else:
                    #place_trade('NFO',trade['EntryOption'], trade['Lot'], 'sell')

                    z=self.broker_collection.find_one({'user':trade['user']})
                    if z['selectedbroker']=='shoonya':
                        ret = self.shoonya[trade['user']].place_order(buy_or_sell='S', product_type='M',
                            exchange=exch, tradingsymbol=option, 
                            quantity=int(optionlot)*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                            retention='DAY', remarks='my_order_001')
                    elif z['selectedbroker']=='aliceblue':
                        instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, option)
                        ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Sell ,
                                     instrument = instrument,
                                     quantity = int(optionlot)*int(trade['lot']),
                                     order_type = OrderType.Market,
                                     product_type =ProductType.Delivery,
                                     price = 0.0,
                                     trigger_price = None,
                                     stop_loss = None,
                                     square_off = None,
                                     trailing_sl = None,
                                     is_amo = False,
                                     order_tag='order1')
                    
                print(ret)
            #print('i am goee')
            pricesss=0
            if option in list(self.prices.keys()):
                pricesss=float(self.prices[option])
            elif option in list(self.sprices.keys()):
                pricesss=float(self.sprices[option])
            else:
                pricesss=float(self.prices[symbol])
            pos={'user':str(trade['user']),'botname':trade['botname'],'time':int(datetime.datetime.now().timestamp()),'symbol':symbol,'entry_price':float(pricesss)
            ,'side':OTYPE,'status':"open",'pnl':0,'lot':trade['lot'],'initial_lot':trade['lot'],
            'optionentry':float(pricesss),'optionexit':float(pricesss),'optionlot':int(optionlot),'optionexpiry':str(optionexpiry),
            'optionname':str(option), 'pnlhalf':0,"decision":"intrade",'BSmode':False,'entrycond':Signal,'exitcond':self.oppocond(Signal),'entry_id':int(datetime.datetime.now().timestamp()),'live':trade['live'],
            'exch':exch,'current_price':float(pricesss),'botcode':trade['botcode'],'optiontoken':int(optiontoken),'trail_stoploss':0,'futureprice':float(pricesss)}
            #print(pos)
            self.opositions_collection.insert_one(pos)
            self.strategy_collection.update_one({'botcode': trade['botcode']}, {'$set': {'position':'in'} })
        except Exception as e:
            print(f"Error in FSELL: {e}")

        
            




    def EBUY(self,trade,symbol):
        try:

            #MainEquitySelect
            option,optionlot,optiontoken=self.MainEquitySelect(symbol)
            #option,optionlot,optionexpiry,optiontoken=self.MainOptionSelect( trade['symbol'],OTYPE, trade['strike'],trade['Expiry'])
            #print(option,optionlot,optiontoken)

            mainoption=option
            side='BUY'
            if symbol in self.topbottombuylist:
                side='BUY'
                #option,optionlot,optiontoken=self.MainEquitySelect(symbol)
            if symbol in self.topbottomselllist:
                side='SELL'
                #option,optionlot,optiontoken=self.MainEquitySelect(symbol)

            
            self.add_symbol_to_websocket(str(option))
            #print(self.prices)
            trade['option']=str(option)

            
            # Checkpoint 5: Determining Exchange
            exch = 'NSE' if trade['symbol'] not in self.Mcxlist else 'MCX'
            print(f"Determined exchange: {exch}")
            z=self.broker_collection.find_one({'user':trade['user']})
            if z['selectedbroker']=='aliceblue':
                instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['option'])


                if type(instrument)==dict:
                    
                    self.add_symbol_to_websocket(str(option))
                    ftok=exch+'|'+str(int(optiontoken))
                    self.add_to_websocket(ftok)
                    instrument = Instrument(exchange=exch, token=int(optiontoken), symbol=trade['symbol'], name=str(option), expiry='', lot_size=int(optionlot))
                    print(instrument)

            print(self.prices)
            if option in list(self.prices.keys()):
                pricesss=float(self.prices[option])
            elif option in list(self.sprices.keys()):
                pricesss=float(self.sprices[option])
            else:
                pricesss=float(self.prices[option])
            
            print('equity price: {}'.format(str(pricesss)))
            #print(instrument)
            accountbalance=0
            #accountbalance=float(self.alice[trade['user']].get_balance()[0]['net'])
            lot=0
            if not trade['live']:
                accountbalance=100000
            if trade['FixedLot'] == 'Fixed':
                lot= int(int(trade['lot'])/float(pricesss))
            elif trade['FixedLot'] == 'QTY':
                lot=int(trade['lot'])
            else:
                lot=int(((float(trade['lot'])/100)*accountbalance)/float(pricesss))
            if lot==0:
                lot=1
            pos={'user':str(trade['user']),'botname':trade['botname'],'time':int(datetime.datetime.now().timestamp()),'symbol':symbol,'entry_price':float(pricesss)
            ,'side':side,'status':"open",'pnl':0,'lot':int(lot),'initial_lot':int(lot),
            'optionentry':float(pricesss),'optionexit':float(pricesss),'optionlot':int(optionlot),'optionexpiry':str('-'),
            'optionname':str(trade['option']), 'pnlhalf':0,"decision":"intrade",'BSmode':True,'entrycond':1,'exitcond':-1,'entry_id':int(datetime.datetime.now().timestamp()),'live':trade['live'],
            'exch':exch,'current_price':float(pricesss),'botcode':trade['botcode'],'optiontoken':int(optiontoken),'trail_stoploss':0,'exittime':int(datetime.datetime.now().timestamp())}
            self.opositions_collection.insert_one(pos)
            self.strategy_collection.update_one({'botcode': trade['botcode']}, {'$set': {'position':'in'} })
            if trade['live']:
                pos=ProductType.Delivery
                pos1='C'
                if trade['positiontype']=='Equity':
                    pos=ProductType.Intraday
                    pos1='I'
                trans=TransactionType.Buy if side == 'BUY' else TransactionType.Sell
                
                z=self.broker_collection.find_one({'user':trade['user']})
                if z['selectedbroker']=='shoonya':
                    ret = self.shoonya[trade['user']].place_order(buy_or_sell='B', product_type=pos1,
                        exchange=exch, tradingsymbol=option, 
                        quantity=int(optionlot)*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                        retention='DAY', remarks='my_order_001')
                elif z['selectedbroker']=='aliceblue':
                    instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, option)
                    ret=self.alice[trade['user']].place_order(transaction_type =trans ,
                                 instrument = instrument,
                                 quantity = int(optionlot)*int(trade['lot']),
                                 order_type = OrderType.Market,
                                 product_type =pos,
                                 price = 0.0,
                                 trigger_price = None,
                                 stop_loss = None,
                                 square_off = None,
                                 trailing_sl = None,
                                 is_amo = False,
                                 order_tag='order1')
                print(ret)

        except Exception as e:
            print(self.prices)
            print(f"Error in EBUY: {e}")

    def EOBUY(self,trade,symbol):
        try:

            #MainEquitySelect
            option,optionlot,optiontoken=self.MainEquitySelect( symbol)
            #option,optionlot,optionexpiry,optiontoken
            self.add_symbol_to_websocket(str(option))
            mainoption=option
            side='BUY'
            if symbol in self.topbottombuylist:
                side='BUY'
                option,optionlot,optionexpiry,optiontoken=self.MainEquityOptionSelect(mainoption, 'CE', 0,'Current Week')
                if datetime.datetime.now().date()>(optionexpiry-datetime.timedelta(days=int(trade['DaysHead']))):
                    option,optionlot,optionexpiry,optiontoken=self.MainEquityOptionSelect(mainoption, 'CE', 0,'Next Week')
            if symbol in self.topbottomselllist:
                side='SELL'
                option,optionlot,optionexpiry,optiontoken=self.MainEquityOptionSelect(mainoption, 'PE', 0,'Current Week')
                if datetime.datetime.now().date()>(optionexpiry-datetime.timedelta(days=int(trade['DaysHead']))):
                    option,optionlot,optionexpiry,optiontoken=self.MainEquityOptionSelect(mainoption, 'PE', 0,'Next Week')
            #option,optionlot,optionexpiry,optiontoken=self.MainOptionSelect( trade['symbol'],OTYPE, trade['strike'],trade['Expiry'])
            
            self.add_symbol_to_websocket(str(option))
            #print(self.prices)
            #print('hellow ')
            trade['option']=str(option)

            
            # Checkpoint 5: Determining Exchange
            exch = 'NFO' if trade['symbol'] not in self.Mcxlist else 'MCX'
            print(f"Determined exchange: {exch}")
            z=self.broker_collection.find_one({'user':trade['user']})
            if z['selectedbroker']=='aliceblue':
                instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['option'])


                if type(instrument)==dict:
                    
                    self.add_symbol_to_websocket(str(option))
                    ftok=exch+'|'+str(int(optiontoken))
                    self.add_to_websocket(ftok)
                    instrument = Instrument(exchange=exch, token=int(optiontoken), symbol=trade['symbol'], name=str(option), expiry='', lot_size=int(optionlot))
                    print(instrument)


            #print(self.prices)
            if option in list(self.prices.keys()):
                pricesss=float(self.prices[option])
            elif option in list(self.sprices.keys()):
                pricesss=float(self.sprices[option])
            else:
                pricesss=float(self.prices[option])
            if mainoption in list( self.prices.keys()):
                mprice=self.prices[mainoption]
            elif mainoption in list( self.sprices.keys()):
                mprice=self.sprices[mainoption]
            else:
                mprice=float(self.prices[mainoption])

            
            print('equity price: {}'.format(str(pricesss)))
            #print(instrument)
            accountbalance=0
            #accountbalance=float(self.alice[trade['user']].get_balance()[0]['net'])
            lot=0
            if not trade['live']:
                accountbalance=100000
            if trade['FixedLot'] == 'Fixed':
                lot= int(int(trade['lot'])/float(pricesss))
            elif trade['FixedLot'] == 'QTY':
                lot=int(trade['lot'])
            else:
                lot=int(((float(trade['lot'])/100)*accountbalance)/float(pricesss))
            if lot==0:
                lot=1
            pos={'user':str(trade['user']),'botname':trade['botname'],'time':int(datetime.datetime.now().timestamp()),'symbol':symbol,'entry_price':float(self.prices[mainoption])
            ,'side':side,'status':"open",'pnl':0,'lot':int(lot),'initial_lot':int(lot),
            'optionentry':float(pricesss),'optionexit':float(pricesss),'optionlot':int(optionlot),'optionexpiry':str(optionexpiry),
            'optionname':str(trade['option']), 'pnlhalf':0,"decision":"intrade",'BSmode':True,'entrycond':1,'exitcond':-1,'entry_id':int(datetime.datetime.now().timestamp()),'live':trade['live'],
            'exch':exch,'current_price':float(mprice),'botcode':trade['botcode'],'optiontoken':int(optiontoken),'trail_stoploss':0,'exittime':int(datetime.datetime.now().timestamp())}
            self.opositions_collection.insert_one(pos)
            self.strategy_collection.update_one({'botcode': trade['botcode']}, {'$set': {'position':'in'} })
            print('i am mini ##############################')
            if trade['live']:
                print('i start firing##################')
                trans=TransactionType.Buy if side == 'BUY' else TransactionType.Sell

                z=self.broker_collection.find_one({'user':trade['user']})
                if z['selectedbroker']=='shoonya':
                    ret = self.shoonya[trade['user']].place_order(buy_or_sell='B', product_type='M',
                        exchange=exch, tradingsymbol=option, 
                        quantity=int(optionlot)*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                        retention='DAY', remarks='my_order_001')
                elif z['selectedbroker']=='aliceblue':
                    instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, option)
                    ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Buy ,
                                 instrument = instrument,
                                 quantity = int(optionlot)*int(trade['lot']),
                                 order_type = OrderType.Market,
                                 product_type =ProductType.Delivery,
                                 price = 0.0,
                                 trigger_price = None,
                                 stop_loss = None,
                                 square_off = None,
                                 trailing_sl = None,
                                 is_amo = False,
                                 order_tag='order1')

                print('tried fired ########################')
                
                print(ret)
            
        except Exception as e:
            #print(self.prices)
            print(f"Error in EOBUY: {e}")
    def EFBUY(self,trade,symbol):
        try:

            #MainEquitySelect
            option,optionlot,optiontoken=self.MainEquitySelect( symbol)
            #option,optionlot,optionexpiry,optiontoken
            mainoption=option
            self.add_symbol_to_websocket(str(option))
            print(option,optionlot,optiontoken)
            side='BUY'
            if symbol in self.topbottombuylist:
                side='BUY'
            if symbol in self.topbottomselllist:
                side='SELL'
            option,optionlot,optionexpiry,optiontoken=self.MainFutureSelect(mainoption,'Current Month')
            if datetime.datetime.now().date()>(optionexpiry-datetime.timedelta(days=int(trade['DaysHead']))):
                option,optionlot,optionexpiry,optiontoken=self.MainFutureSelect(mainoption,'Next Month')
            #option,optionlot,optionexpiry,optiontoken=self.MainOptionSelect( trade['symbol'],OTYPE, trade['strike'],trade['Expiry'])
            print(option,optionlot,optionexpiry,optiontoken)
            self.add_symbol_to_websocket(str(option))
            #print(self.prices)
            trade['option']=str(option)

            
            # Checkpoint 5: Determining Exchange
            exch = 'NFO' if trade['symbol'] not in self.Mcxlist else 'MCX'
            print(f"Determined exchange: {exch}")
            z=self.broker_collection.find_one({'user':trade['user']})
            if z['selectedbroker']=='aliceblue':
                instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['option'])


                if type(instrument)==dict:
                    
                    self.add_symbol_to_websocket(str(option))
                    ftok=exch+'|'+str(int(optiontoken))
                    self.add_to_websocket(ftok)
                    instrument = Instrument(exchange=exch, token=int(optiontoken), symbol=trade['symbol'], name=str(option), expiry='', lot_size=int(optionlot))
                    print(instrument)

            print(self.prices)
            if option in list(self.prices.keys()):
                pricesss=float(self.prices[option])
            elif option in list(self.sprices.keys()):
                pricesss=float(self.sprices[option])
            else:
                pricesss=float(self.prices[option])
            if mainoption in list( self.prices.keys()):
                mprice=self.prices[mainoption]
            elif mainoption in list( self.sprices.keys()):
                mprice=self.sprices[mainoption]
            else:
                mprice=float(self.prices[mainoption])
            print('equity price: {}'.format(str(pricesss)))
            
            accountbalance=0
            #accountbalance=float(self.alice[trade['user']].get_balance()[0]['net'])
            lot=1
            if not trade['live']:
                accountbalance=100000
            if trade['FixedLot'] == 'Fixed':
                lot= int(int(trade['lot'])/float(pricesss))
            elif trade['FixedLot'] == 'QTY':
                lot=int(trade['lot'])
            else:
                lot=int(((float(trade['lot'])/100)*accountbalance)/float(pricesss))
            if lot==0:
                lot=1
            print('i am mini ##############################')
            if trade['live']:
                print('i start firing##################')
                trans=TransactionType.Buy if side == 'BUY' else TransactionType.Sell
                z=self.broker_collection.find_one({'user':trade['user']})
                if z['selectedbroker']=='shoonya':
                    ret = self.shoonya[trade['user']].place_order(buy_or_sell='B', product_type='M',
                        exchange=exch, tradingsymbol=option, 
                        quantity=int(optionlot)*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                        retention='DAY', remarks='my_order_001')
                elif z['selectedbroker']=='aliceblue':
                    instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, option)
                    ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Buy ,
                                 instrument = instrument,
                                 quantity = int(optionlot)*int(trade['lot']),
                                 order_type = OrderType.Market,
                                 product_type =ProductType.Delivery,
                                 price = 0.0,
                                 trigger_price = None,
                                 stop_loss = None,
                                 square_off = None,
                                 trailing_sl = None,
                                 is_amo = False,
                                 order_tag='order1')


                print('tried fired ########################')
                print(ret)
                

            pos={'user':str(trade['user']),'botname':trade['botname'],'time':int(datetime.datetime.now().timestamp()),'symbol':symbol,'entry_price':float(self.prices[option])
            ,'side':side,'status':"open",'pnl':0,'lot':int(lot),'initial_lot':int(lot),
            'optionentry':float(pricesss),'optionexit':float(pricesss),'optionlot':int(optionlot),'optionexpiry':str(optionexpiry),
            'optionname':str(trade['option']), 'pnlhalf':0,"decision":"intrade",'BSmode':True,'entrycond':1,'exitcond':-1,'entry_id':int(datetime.datetime.now().timestamp()),'live':trade['live'],
            'exch':exch,'current_price':float(mprice),'botcode':trade['botcode'],'optiontoken':int(optiontoken),'trail_stoploss':0,'exittime':int(datetime.datetime.now().timestamp())}
            print(pos)

            self.opositions_collection.insert_one(pos)
            self.strategy_collection.update_one({'botcode': trade['botcode']}, {'$set': {'position':'in'} })
        except Exception as e:
            #print(self.prices)
            print(f"Error in EFBUY: {e}")


    def FHOBUY(self, trade, OTYPE, Signal,temp):
        try:
            print("Starting OBUY execution.")

            # Checkpoint 1: Logging Initial Trade Information
            print("Checkpoint 1: Trade Information")
            print(f"Trade details: {trade}")
            print(f"Order Type: {OTYPE}, Signal: {Signal}")

            # Checkpoint 2: Option Selection
            print("Checkpoint 2: Option Selection Starting")
            option, optionlot, optionexpiry, optiontoken = self.MainOptionSelect(
                trade['symbol'], OTYPE, temp['strike'], temp['expiry']
            )
            print(f"Option selected - Name: {option}, Lot: {optionlot}, Expiry: {optionexpiry}, Token: {optiontoken}")

            # Checkpoint 3: Rollover Condition
            rollover1 = datetime.datetime.strptime(str(optionexpiry) + ' ' + str(trade['RolloverTime']), "%Y-%m-%d %H:%M")
            print("Checkpoint 3: Calculated rollover time:", rollover1)
            if (datetime.datetime.now() + datetime.timedelta(days=trade['DaysHead'])) >= rollover1:
                print("Rollover condition met, updating expiry.")
                if 'Current Week' in temp['expiry']:
                    trade['Expiry'] = 'Next Week'
                elif 'Current Month' in temp['expiry']:
                    trade['Expiry'] = 'Next Month'
                option, optionlot, optionexpiry, optiontoken = self.MainOptionSelect(
                    trade['symbol'], OTYPE, temp['strike'], temp['expiry']
                )
                print(f"Updated option - Name: {option}, Expiry: {optionexpiry}, Token: {optiontoken}")

            # WebSocket Connection and Pricing
            print("Checkpoint 4: Adding Option to WebSocket and Setting Trade Option")
            option = str(option)
            self.add_symbol_to_websocket(option)
            trade['option'] = option
            print(f"Option added to WebSocket: {option}")

            # Checkpoint 5: Determining Exchange
            exch = 'NFO' if trade['symbol'] not in self.Mcxlist else 'MCX'
            print(f"Determined exchange: {exch}")
            z=self.broker_collection.find_one({'user':trade['user']})
            if z['selectedbroker']=='aliceblue':
                instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['option'])


                if type(instrument)==dict:
                    
                    self.add_symbol_to_websocket(str(option))
                    ftok=exch+'|'+str(int(optiontoken))
                    self.add_to_websocket(ftok)
                    instrument = Instrument(exchange=exch, token=int(optiontoken), symbol=trade['symbol'], name=str(option), expiry='', lot_size=int(optionlot))
                    print(instrument)

            # WebSocket Retry Logic
            if self.websocketretry > 10:
                print("Checkpoint 7: WebSocket retry threshold exceeded, resetting.")
                #self.api.subscribe(self.subscribe_list)
                self.add_symbol_to_websocket(option)
                self.websocketretry = 0 if option not in list(self.prices.keys()) else self.websocketretry
            if option not in list(self.prices.keys()):
                self.websocketretry += 1
                print(f"Incrementing WebSocket retry count: {self.websocketretry}")

            # Pricing Data
            print("Checkpoint 8: Retrieving Price for Option")
            if option in list(self.prices.keys()):
                pricesss = float(self.prices[option])
            elif option in list(self.sprices.keys()):
                pricesss = float(self.sprices[option])
            else:
                pricesss = float(self.prices[option])
            print(f"Option price: {pricesss}")

            # Order Placement Logic
            if trade['live']:
                print("Checkpoint 9: Starting Order Placement")
                lot = temp['lot']
                if lot > 20:
                    totalquant = [trade['slicing']] * (lot // trade['slicing'])
                    if lot % trade['slicing'] > 0:
                        totalquant.append(lot % trade['slicing'])
                    print(f"Order slicing into quantities: {totalquant}")
                    for quant in totalquant:
                        z=self.broker_collection.find_one({'user':trade['user']})
                        if z['selectedbroker']=='shoonya':
                            ret = self.shoonya[trade['user']].place_order(buy_or_sell='B', product_type='M',
                                exchange=exch, tradingsymbol=trade['option'], 
                                quantity=int(optionlot)*int(quant), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                retention='DAY', remarks='my_order_001')
                        elif z['selectedbroker']=='aliceblue':
                            instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['option'])
                            ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Buy ,
                                         instrument = instrument,
                                         quantity = int(optionlot)*int(quant),
                                         order_type = OrderType.Market,
                                         product_type =ProductType.Delivery,
                                         price = 0.0,
                                         trigger_price = None,
                                         stop_loss = None,
                                         square_off = None,
                                         trailing_sl = None,
                                         is_amo = False,
                                         order_tag='order1')
                        print(f"Order placed with quantity {quant}. Response: {ret}")
                else:
                    z=self.broker_collection.find_one({'user':trade['user']})
                    if z['selectedbroker']=='shoonya':
                        ret = self.shoonya[trade['user']].place_order(buy_or_sell='B', product_type='M',
                            exchange=exch, tradingsymbol=trade['option'], 
                            quantity=int(optionlot)*int(temp['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                            retention='DAY', remarks='my_order_001')
                    elif z['selectedbroker']=='aliceblue':
                        instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['option'])
                        ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Buy ,
                                     instrument = instrument,
                                     quantity = int(optionlot)*int(temp['lot']),
                                     order_type = OrderType.Market,
                                     product_type =ProductType.Delivery,
                                     price = 0.0,
                                     trigger_price = None,
                                     stop_loss = None,
                                     square_off = None,
                                     trailing_sl = None,
                                     is_amo = False,
                                     order_tag='order1')
                    print(f"Order placed for full lot: {ret}")

            # Final Position Data
            print("Checkpoint 10: Creating Position Entry")
            pos = {
                'user': trade['user'],
                'botname': trade['botname'],
                'time': int(datetime.datetime.now().timestamp()),
                'symbol': trade['symbol'],
                'entry_price': float(self.prices[trade['symbol']]),
                'side': OTYPE,
                'status': "open",
                'pnl': 0,
                'lot': trade['lot'],
                'initial_lot': trade['lot'],
                'optionentry': float(pricesss),
                'optionexit': float(pricesss),
                'optionlot': int(optionlot),
                'optionexpiry': str(optionexpiry),
                'optionname': option,
                'pnlhalf': 0,
                "decision": "intrade",
                'BSmode': True,
                'entrycond': Signal,
                'exitcond': self.oppocond(Signal),
                'entry_id': int(datetime.datetime.now().timestamp()),
                'live': trade['live'],
                'exch': exch,
                'current_price': float(self.prices[trade['symbol']]),
                'botcode': trade['botcode'],
                'optiontoken': int(optiontoken),
                'trail_stoploss': 0,
                'futureprice': float(self.prices.get(f"{trade['symbol']}-I", 0)),
                'template':temp
            }
            print(f"Position data: {pos}")
 
            # Insert into Database
            print("Checkpoint 11: Inserting Position Data to Database")
            #self.opositions_collection.insert_one(pos)
            #self.strategy_collection.update_one({'botcode': trade['botcode']}, {'$set': {'position': 'in'}})
            print("Position data inserted successfully.")
            return pos

        except Exception as e:
            print(f"Error in FHOBUY: {e}")

    def OBUY(self, trade, OTYPE, Signal):
        try:
            print("Starting OBUY execution.")

            # Checkpoint 1: Logging Initial Trade Information
            print("Checkpoint 1: Trade Information")
            print(f"Trade details: {trade}")
            print(f"Order Type: {OTYPE}, Signal: {Signal}")

            # Checkpoint 2: Option Selection
            print("Checkpoint 2: Option Selection Starting")
            option, optionlot, optionexpiry, optiontoken = self.MainOptionSelect(
                trade['symbol'], OTYPE, trade['strike'], trade['Expiry']
            )
            print(f"Option selected - Name: {option}, Lot: {optionlot}, Expiry: {optionexpiry}, Token: {optiontoken}")

            # Checkpoint 3: Rollover Condition
            rollover1 = datetime.datetime.strptime(str(optionexpiry) + ' ' + str(trade['RolloverTime']), "%Y-%m-%d %H:%M")
            print("Checkpoint 3: Calculated rollover time:", rollover1)
            if (datetime.datetime.now() + datetime.timedelta(days=trade['DaysHead'])) >= rollover1:
                print("Rollover condition met, updating expiry.")
                if 'Current Week' in trade['Expiry']:
                    trade['Expiry'] = 'Next Week'
                elif 'Current Month' in trade['Expiry']:
                    trade['Expiry'] = 'Next Month'
                option, optionlot, optionexpiry, optiontoken = self.MainOptionSelect(
                    trade['symbol'], OTYPE, trade['strike'], trade['Expiry']
                )
                print(f"Updated option - Name: {option}, Expiry: {optionexpiry}, Token: {optiontoken}")

            # WebSocket Connection and Pricing
            print("Checkpoint 4: Adding Option to WebSocket and Setting Trade Option")
            option = str(option)
            self.add_symbol_to_websocket(option)
            trade['option'] = option
            print(f"Option added to WebSocket: {option}")

            # Checkpoint 5: Determining Exchange
            exch = 'NFO' if trade['symbol'] not in self.Mcxlist else 'MCX'
            print(f"Determined exchange: {exch}")
            z=self.broker_collection.find_one({'user':trade['user']})
            if z['selectedbroker']=='aliceblue':
                instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['option'])


                if type(instrument)==dict:
                    
                    self.add_symbol_to_websocket(str(option))
                    ftok=exch+'|'+str(int(optiontoken))
                    self.add_to_websocket(ftok)
                    instrument = Instrument(exchange=exch, token=int(optiontoken), symbol=trade['symbol'], name=str(option), expiry='', lot_size=int(optionlot))
                    print(instrument)

            # WebSocket Retry Logic
            if self.websocketretry > 10:
                print("Checkpoint 7: WebSocket retry threshold exceeded, resetting.")
                #self.api.subscribe(self.subscribe_list)
                self.add_symbol_to_websocket(option)
                self.websocketretry = 0 if option not in list(self.prices.keys()) else self.websocketretry
            if option not in list(self.prices.keys()):
                self.websocketretry += 1
                print(f"Incrementing WebSocket retry count: {self.websocketretry}")

            # Pricing Data
            print("Checkpoint 8: Retrieving Price for Option")
            if option in list(self.prices.keys()):
                pricesss = float(self.prices[option])
            elif option in list(self.sprices.keys()):
                pricesss = float(self.sprices[option])
            else:
                pricesss = float(self.prices[option])
            print(f"Option price: {pricesss}")

            # Order Placement Logic
            if trade['live']:
                print("Checkpoint 9: Starting Order Placement")
                lot = trade['lot']
                if lot > 20:
                    totalquant = [trade['slicing']] * (lot // trade['slicing'])
                    if lot % trade['slicing'] > 0:
                        totalquant.append(lot % trade['slicing'])
                    print(f"Order slicing into quantities: {totalquant}")
                    for quant in totalquant:
                        z=self.broker_collection.find_one({'user':trade['user']})
                        if z['selectedbroker']=='shoonya':
                            ret = self.shoonya[trade['user']].place_order(buy_or_sell='B', product_type='M',
                                exchange=exch, tradingsymbol=trade['option'], 
                                quantity=int(optionlot)*int(quant), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                retention='DAY', remarks='my_order_001')
                        elif z['selectedbroker']=='aliceblue':
                            instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['option'])
                            ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Buy ,
                                         instrument = instrument,
                                         quantity = int(optionlot)*int(quant),
                                         order_type = OrderType.Market,
                                         product_type =ProductType.Delivery,
                                         price = 0.0,
                                         trigger_price = None,
                                         stop_loss = None,
                                         square_off = None,
                                         trailing_sl = None,
                                         is_amo = False,
                                         order_tag='order1')
                        print(f"Order placed with quantity {quant}. Response: {ret}")
                else:
                    z=self.broker_collection.find_one({'user':trade['user']})
                    if z['selectedbroker']=='shoonya':
                        ret = self.shoonya[trade['user']].place_order(buy_or_sell='B', product_type='M',
                            exchange=exch, tradingsymbol=trade['option'], 
                            quantity=int(optionlot)*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                            retention='DAY', remarks='my_order_001')
                    elif z['selectedbroker']=='aliceblue':
                        instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['option'])
                        ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Buy ,
                                     instrument = instrument,
                                     quantity = int(optionlot)*int(trade['lot']),
                                     order_type = OrderType.Market,
                                     product_type =ProductType.Delivery,
                                     price = 0.0,
                                     trigger_price = None,
                                     stop_loss = None,
                                     square_off = None,
                                     trailing_sl = None,
                                     is_amo = False,
                                     order_tag='order1')
                    print(f"Order placed for full lot: {ret}")

            # Final Position Data
            print("Checkpoint 10: Creating Position Entry")
            pos = {
                'user': trade['user'],
                'botname': trade['botname'],
                'time': int(datetime.datetime.now().timestamp()),
                'symbol': trade['symbol'],
                'entry_price': float(self.prices[trade['symbol']]),
                'side': OTYPE,
                'status': "open",
                'pnl': 0,
                'lot': trade['lot'],
                'initial_lot': trade['lot'],
                'optionentry': float(pricesss),
                'optionexit': float(pricesss),
                'optionlot': int(optionlot),
                'optionexpiry': str(optionexpiry),
                'optionname': option,
                'pnlhalf': 0,
                "decision": "intrade",
                'BSmode': True,
                'entrycond': Signal,
                'exitcond': self.oppocond(Signal),
                'entry_id': int(datetime.datetime.now().timestamp()),
                'live': trade['live'],
                'exch': exch,
                'current_price': float(self.prices[trade['symbol']]),
                'botcode': trade['botcode'],
                'optiontoken': int(optiontoken),
                'trail_stoploss': 0,
                'futureprice': float(self.prices.get(f"{trade['symbol']}-I", 0))
            }
            print(f"Position data: {pos}")

            # Insert into Database
            print("Checkpoint 11: Inserting Position Data to Database")
            self.opositions_collection.insert_one(pos)
            self.strategy_collection.update_one({'botcode': trade['botcode']}, {'$set': {'position': 'in'}})
            print("Position data inserted successfully.")

        except Exception as e:
            print(f"Error in OBUY: {e}")

    def HOBUY(self,trade,OTYPE,Signal,mode='r'):
        try:
            pos1=[]
            if mode.upper() =='HEDGE':
                option,optionlot,optionexpiry,optiontoken=self.MainOptionSelect( trade['symbol'],OTYPE, trade['hedgestrike'],trade['hedgeexpiry'])
            
                rollover1=datetime.datetime.strptime(str(optionexpiry)+' '+str(trade['RolloverTime']), "%Y-%m-%d %H:%M")
                if (datetime.datetime.now()+datetime.timedelta(days=trade['DaysHead']))>=rollover1:
                    
                    if 'Current Week' in trade['Expiry']:
                        trade['hedgeexpiry']='Next Week'
                    elif 'Current Month' in trade['Expiry']:
                        trade['hedgeexpiry']='Next Month'

                    option,optionlot,optionexpiry,optiontoken=self.MainOptionSelect(trade['symbol'],OTYPE, trade['hedgestrike'],trade['hedgeexpiry'])             


                #print('gta5')
                option=str(option)
                print(option)
                

                
                self.add_symbol_to_websocket(str(option))
                #print(self.prices)
                trade['option']=str(option)

                exch='NFO'
                if trade['symbol'] in self.Mcxlist:
                    exch='MCX'
                z=self.broker_collection.find_one({'user':trade['user']})
                if z['selectedbroker']=='aliceblue':
                    instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['option'])


                    if type(instrument)==dict:
                        
                        self.add_symbol_to_websocket(str(option))
                        ftok=exch+'|'+str(int(optiontoken))
                        self.add_to_websocket(ftok)
                        instrument = Instrument(exchange=exch, token=int(optiontoken), symbol=trade['symbol'], name=str(option), expiry='', lot_size=int(optionlot))
                        print(instrument)
                if self.websocketretry >10:
                    #self.api.close_websocket()
                    
                    #self.api.subscribe(self.subscribe_list)
                    self.add_symbol_to_websocket(option)
                    if option not in list(self.prices.keys()):
                        self.websocketretry=0
                if option not in list(self.prices.keys()):
                    self.websocketretry=self.websocketretry+1
                if option in list(self.prices.keys()):
                    pricesss=float(self.prices[option])
                elif option in list(self.sprices.keys()):
                    pricesss=float(self.sprices[option])
                else:
                    pricesss=float(self.prices[option])

                print('option price: {}'.format(str(pricesss)))
                
                if trade['live']:
                    lot=trade['lot']
                    if lot>20:
                        totalquant=[trade['slicing']]*int(lot/trade['slicing'])
                        if (lot%trade['slicing'])>0 :
                            totalquant.append(lot%trade['slicing'])
                        for quant in totalquant:
                            #place_trade('NFO',trade['EntryOption'], quant, 'sell')
                            z=self.broker_collection.find_one({'user':trade['user']})
                            if z['selectedbroker']=='shoonya':
                                ret = self.shoonya[trade['user']].place_order(buy_or_sell='B', product_type='M',
                                    exchange=exch, tradingsymbol=trade['option'], 
                                    quantity=int(optionlot)*int(quant), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                    retention='DAY', remarks='my_order_001')
                            elif z['selectedbroker']=='aliceblue':
                                instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['option'])
                                ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Buy ,
                                             instrument = instrument,
                                             quantity = int(optionlot)*int(quant),
                                             order_type = OrderType.Market,
                                             product_type =ProductType.Delivery,
                                             price = 0.0,
                                             trigger_price = None,
                                             stop_loss = None,
                                             square_off = None,
                                             trailing_sl = None,
                                             is_amo = False,
                                             order_tag='order1')

                    else:
                        #place_trade('NFO',trade['EntryOption'], trade['Lot'], 'sell')
                        z=self.broker_collection.find_one({'user':trade['user']})
                        if z['selectedbroker']=='shoonya':
                            ret = self.shoonya[trade['user']].place_order(buy_or_sell='B', product_type='M',
                                exchange=exch, tradingsymbol=trade['option'], 
                                quantity=int(optionlot)*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                retention='DAY', remarks='my_order_001')
                        elif z['selectedbroker']=='aliceblue':
                            instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['option'])
                            ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Buy ,
                                         instrument = instrument,
                                         quantity = int(optionlot)*int(trade['lot']),
                                         order_type = OrderType.Market,
                                         product_type =ProductType.Delivery,
                                         price = 0.0,
                                         trigger_price = None,
                                         stop_loss = None,
                                         square_off = None,
                                         trailing_sl = None,
                                         is_amo = False,
                                         order_tag='order1')
                        
                        print(ret)
                        print(instrument)
                        print('emnd')
                        
                    print(ret)

                pos={'user':str(trade['user']),'botname':trade['botname'],'time':int(datetime.datetime.now().timestamp()),'symbol':trade['symbol'],'entry_price':float(self.prices[trade['symbol']])
                ,'side':OTYPE,'status':"open",'pnl':0,'lot':trade['lot'],'initial_lot':trade['lot'],
                'optionentry':float(pricesss),'optionexit':float(pricesss),'optionlot':int(optionlot),'optionexpiry':str(optionexpiry),
                'optionname':str(option), 'pnlhalf':0,"decision":"intrade",'BSmode':True,'entrycond':Signal,'exitcond':self.oppocond(Signal),'entry_id':int(datetime.datetime.now().timestamp()),'live':trade['live'],
                'exch':exch,'current_price':float(self.prices[trade['symbol']]),'botcode':trade['botcode'],'optiontoken':int(optiontoken),'trail_stoploss':0,'futureprice':float(self.prices[str(trade['symbol']+'-I')])}
                #print(pos)
                pos1.append(pos)
                return pos
            else:
                option,optionlot,optionexpiry,optiontoken=self.MainOptionSelect( trade['symbol'],OTYPE, trade['strike'],trade['expiry'])
                
                rollover1=datetime.datetime.strptime(str(optionexpiry)+' '+str(trade['RolloverTime']), "%Y-%m-%d %H:%M")
                if (datetime.datetime.now()+datetime.timedelta(days=trade['DaysHead']))>=rollover1:
                    
                    if 'Current Week' in trade['Expiry']:
                        trade['Expiry']='Next Week'
                    elif 'Current Month' in trade['Expiry']:
                        trade['Expiry']='Next Month'

                    option,optionlot,optionexpiry,optiontoken=self.MainOptionSelect(trade['symbol'],OTYPE, trade['strike'],trade['expiry'])             


                #print('gta5')
                option=str(option)
                print(option)
                

                
                self.add_symbol_to_websocket(str(option))
                #print(self.prices)
                trade['option']=str(option)

                exch='NFO'
                if trade['symbol'] in self.Mcxlist:
                    exch='MCX'
                z=self.broker_collection.find_one({'user':trade['user']})
                if z['selectedbroker']=='aliceblue':
                    instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['option'])


                    if type(instrument)==dict:
                        
                        self.add_symbol_to_websocket(str(option))
                        ftok=exch+'|'+str(int(optiontoken))
                        self.add_to_websocket(ftok)
                        instrument = Instrument(exchange=exch, token=int(optiontoken), symbol=trade['symbol'], name=str(option), expiry='', lot_size=int(optionlot))
                        print(instrument)
                if self.websocketretry >10:
                    #self.api.close_websocket()
                    
                    #self.api.subscribe(self.subscribe_list)
                    self.add_symbol_to_websocket(option)
                    if option not in list(self.prices.keys()):
                        self.websocketretry=0
                if option not in list(self.prices.keys()):
                    self.websocketretry=self.websocketretry+1
                if option in list(self.prices.keys()):
                    pricesss=float(self.prices[option])
                elif option in list(self.sprices.keys()):
                    pricesss=float(self.sprices[option])
                else:
                    pricesss=float(self.prices[option])

                print('option price: {}'.format(str(pricesss)))
                
                if trade['live']:
                    lot=trade['lot']
                    if lot>20:
                        totalquant=[trade['slicing']]*int(lot/trade['slicing'])
                        if (lot%trade['slicing'])>0 :
                            totalquant.append(lot%trade['slicing'])
                        for quant in totalquant:
                            #place_trade('NFO',trade['EntryOption'], quant, 'sell')
                            z=self.broker_collection.find_one({'user':trade['user']})
                            if z['selectedbroker']=='shoonya':
                                ret = self.shoonya[trade['user']].place_order(buy_or_sell='B', product_type='M',
                                    exchange=exch, tradingsymbol=trade['option'], 
                                    quantity=int(optionlot)*int(quant), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                    retention='DAY', remarks='my_order_001')
                            elif z['selectedbroker']=='aliceblue':
                                instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['option'])
                                ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Buy ,
                                             instrument = instrument,
                                             quantity = int(optionlot)*int(quant),
                                             order_type = OrderType.Market,
                                             product_type =ProductType.Delivery,
                                             price = 0.0,
                                             trigger_price = None,
                                             stop_loss = None,
                                             square_off = None,
                                             trailing_sl = None,
                                             is_amo = False,
                                             order_tag='order1')
                    else:
                        #place_trade('NFO',trade['EntryOption'], trade['Lot'], 'sell')
                        z=self.broker_collection.find_one({'user':trade['user']})
                        if z['selectedbroker']=='shoonya':
                            ret = self.shoonya[trade['user']].place_order(buy_or_sell='B', product_type='M',
                                exchange=exch, tradingsymbol=trade['option'], 
                                quantity=int(optionlot)*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                retention='DAY', remarks='my_order_001')
                        elif z['selectedbroker']=='aliceblue':
                            instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['option'])
                            ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Buy ,
                                         instrument = instrument,
                                         quantity = int(optionlot)*int(trade['lot']),
                                         order_type = OrderType.Market,
                                         product_type =ProductType.Delivery,
                                         price = 0.0,
                                         trigger_price = None,
                                         stop_loss = None,
                                         square_off = None,
                                         trailing_sl = None,
                                         is_amo = False,
                                         order_tag='order1')
                        print(ret)
                        print(instrument)
                        print('emnd')
                        
                    print(ret)

                pos={'user':str(trade['user']),'botname':trade['botname'],'time':int(datetime.datetime.now().timestamp()),'symbol':trade['symbol'],'entry_price':float(self.prices[trade['symbol']])
                ,'side':OTYPE,'status':"open",'pnl':0,'lot':trade['lot'],'initial_lot':trade['lot'],
                'optionentry':float(pricesss),'optionexit':float(pricesss),'optionlot':int(optionlot),'optionexpiry':str(optionexpiry),
                'optionname':str(option), 'pnlhalf':0,"decision":"intrade",'BSmode':True,'entrycond':Signal,'exitcond':self.oppocond(Signal),'entry_id':int(datetime.datetime.now().timestamp()),'live':trade['live'],
                'exch':exch,'current_price':float(self.prices[trade['symbol']]),'botcode':trade['botcode'],'optiontoken':int(optiontoken),'trail_stoploss':0,'futureprice':float(self.prices[str(trade['symbol']+'-I')])
                ,'Hedgepairs':pos1

                }
                #print(pos)
                return pos
            #self.opositions_collection.insert_one(pos)
            #self.strategy_collection.update_one({'botcode': trade['botcode']}, {'$set': {'position':'in'} })
        except Exception as e:
            #print(self.prices)
            print(f"Error in HOBUY: {e}")

    def oppocond(self,Signal):
        if Signal==1:
            return -1
        else:
            return 1

    def EBUYEXIT(self,trade1):
        try:
            config=trade1
            trades=list(self.opositions_collection.find({'botcode':config['botcode'],'status':'open','user':config['user']}))
            #print(trades)
            for trade in trades:
                #print(len(trades))
                if trade is not None:
                    #print(trade['optionname'])
                    opppp=False
                    #print(len(trades))
                    if trade['optionname'] not in list(self.prices.keys()):
                        #print('i am trying to get option')
                        #print(trade['optionname'])
                        opppp=self.add_symbol_to_websocket(trade['optionname'])

                    if config['strategy']=='SSEQUITYFNO':
                        if (trade['symbol']+'-EQ') not in list(self.prices.keys()):
                            opppp=self.add_symbol_to_websocket(trade['symbol']+'-EQ')

                    
                    if trade['optionname'] in list(self.prices.keys()):
                        pricesss=float(self.prices[trade['optionname']])
                    elif trade['optionname'] in list(self.sprices.keys()):
                        pricesss=float(self.sprices[trade['optionname']])
                    else:
                        #print('ia m godinisds')
                        pricesss=float(self.prices[trade['optionname']])
                    #print('hello')
                    trade['current_price']=self.prices[(trade['symbol']+'-EQ')]
                    #print('hello1')
                    #print((trade['symbol']+'-EQ'))
                    #print(trade['current_price'])
                    trade['optionexit']=pricesss
                    #print('hello2')
                    #print(self.prices)
                    #print(self.sprices)
                    trade['pnl']=int((pricesss-trade['optionentry'])*trade['lot']*trade['optionlot'])
                    if config['strategy']=='SSEQUITYFNO':
                        if trade['side']=='BUY' and  config['positiontype']=='Future':
                            trade['pnl']=int((pricesss-trade['optionentry'])*trade['lot']*trade['optionlot'])
                        if trade['side']!='BUY' and config['positiontype']=='Future':
                            trade['pnl']=int((trade['optionentry']-pricesss)*trade['lot']*trade['optionlot'])
                        if trade['side']!='BUY' and config['positiontype']=='Equity':
                            trade['pnl']=int((trade['optionentry']-pricesss)*trade['lot']*trade['optionlot'])
                    
                    #print('hello3')
                    perlotpnl=int((pricesss-trade['optionentry'])*trade['optionlot'])
                    
                    Signal=False
                    if trade['side'] =='BUY':
                        if trade['symbol'] not in list(self.breakoutexit.keys()):
                            self.breakoutexit[trade['symbol']]=False
                        if config['strategy']=='SSEQUITYFNO':
                            if (trade['symbol'] not in self.topbottombuylist) or  (trade['symbol'] not in self.topbottomsymbol) or  (trade['symbol'] not in list(self.tok_symbols.keys())) or ( trade['symbol'] not in list(self.equitytransformer.keys())):

                                a,b,c=self.MainEquitySelect(trade['symbol'] )#k.iloc[-1]['TradingSymbol'], k.iloc[-1]['LotSize'], int(k.iloc[-1]['Token'])
                                self.tok_symbols[trade['symbol']]='NSE|'+str(c)
                                self.symbols_tok[('NSE|'+str(c))]=a
                                self.topbottomsymbol.append(trade['symbol'] )
                                self.equitytransformer[trade['symbol']]=a
                                self.inverseequitytransformer[a]=trade['symbol'] 
                                self.topbottombuylist.append(trade['symbol'])

                        if config['strategy']=='SSEQUITYFNO':
                            Signal=self.breakoutexit[trade['symbol']]
                    if trade['side'] =='SELL':
                        if trade['symbol'] not in list(self.breakoutexitsell.keys()):
                            self.breakoutexitsell[trade['symbol']]=False
                        if config['strategy']=='SSEQUITYFNO':
                            if (trade['symbol'] not in self.topbottomselllist)  or (trade['symbol'] not in self.topbottomsymbol) or  (trade['symbol'] not in list(self.tok_symbols.keys())) or ( trade['symbol'] not in list(self.equitytransformer.keys())):
                                a,b,c=self.MainEquitySelect(trade['symbol'] )#k.iloc[-1]['TradingSymbol'], k.iloc[-1]['LotSize'], int(k.iloc[-1]['Token'])
                                self.tok_symbols[trade['symbol']]='NSE|'+str(c)
                                self.symbols_tok[('NSE|'+str(c))]=a
                                self.topbottomsymbol.append(trade['symbol'] )
                                self.equitytransformer[trade['symbol']]=a
                                self.inverseequitytransformer[a]=trade['symbol'] 
                                self.topbottomselllist.append(trade['symbol'])

                        if config['strategy']=='SSEQUITYFNO':
                            Signal=self.breakoutexitsell[trade['symbol']]
                    userr=trade['user']
                    #print('hello2')
                    if config['trail']==1:
                        if 'trail_stoploss' not in list(trade.keys()):
                            trade['trail_stoploss']=0
                        kti=config['trail_stoploss']*2
                        dti=int(perlotpnl/config['trail_stoploss'])

                        if perlotpnl>=kti and trade['trail_stoploss']==0:
                            
                            trade['trail_stoploss']=config['trail_stoploss']
                        elif perlotpnl>=kti and trade['trail_stoploss'] !=0:
                            fti=int(trade['trail_stoploss']/config['trail_stoploss'])
                            #if fti >1:
                            if (dti-fti) > 1:
                                trade['trail_stoploss']=trade['trail_stoploss']+config['trail_stoploss']
                    else:
                        trade['trail_stoploss']=0
                    #print('helo3')
                    if config['pct_point']:
                        ex=(trade['optionentry'])*(1+(config['tp']/100))
                        sl=(trade['optionentry'])*(1-(config['sl']/100))
                    else:
                        ex=(trade['optionentry'])+config['tp']
                        sl=(trade['optionentry'])-config['sl']

                    if (config['strategy']=='SSEQUITYFNO') and (config['positiontype']=='Equity') and (trade['pnl']>=(config['tp'])) and config['pnlexit_tpslexit']:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### PNL TP HIT ### ')
                        trade['status']='close'
                        config['position']='out'
                        if trade['live']:
                            self.mainebuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })

                    elif (config['strategy']=='SSEQUITYFNO') and  (config['positiontype']=='Equity') and (trade['pnl'] <= -(config['sl'])) and config['pnlexit_tpslexit']:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### PNL SL HIT ### ')
                        trade['status']='close'
                        if trade['live']:
                            self.mainebuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())                 
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                    elif (trade['pnl']>=(config['tp']*int(config['lot']))) and config['pnlexit_tpslexit']:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### PNL TP HIT ### ')
                        trade['status']='close'
                        config['position']='out'
                        if trade['live']:
                            self.mainebuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })

                    elif (trade['pnl'] <= -(config['sl']*int(config['lot']))) and config['pnlexit_tpslexit']:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### PNL SL HIT ### ')
                        trade['status']='close'
                        if trade['live']:
                            self.mainebuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())                 
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                    
                    elif  (trade['pnl'] <= (trade['trail_stoploss']*int(config['lot']))) and trade['trail_stoploss']!=0 and config['trail']==1:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### DAY TRAIL SL HIT ### ')
                        trade['status']='close'
                        config['position']='out'
                        if trade['live']:
                            self.mainebuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                    
                    elif (trade['optionexit']>ex) and not config['pnlexit_tpslexit']:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### TP HIT ### ')
                        trade['status']='close'
                        config['position']='out'
                        if trade['live']:
                            self.mainebuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                    
                    elif (trade['optionexit']<sl) and not config['pnlexit_tpslexit']:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### SL HIT ### ')
                        trade['status']='close'
                        config['position']='out'
                        if trade['live']:
                            self.mainebuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                    #print('hello4')
                    if trade['decision']=='exitit':
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### USER EXIT HIT ### ')
                        trade['status']='close'
                        config['position']='out'
                        if trade['live']:
                            self.mainebuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })  
                    elif Signal:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### USER Signal EXIT HIT ### ')
                        trade['status']='close'
                        config['position']='out'
                        if trade['live']:
                            self.mainebuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })                    
                    elif config['status']=='paused':
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### BOT EXIT HIT ### ')
                        trade['status']='close'
                        config['position']='out'
                        if trade['live']:
                            self.mainebuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                    elif config['status']=='closed':
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### BOT EXIT HIT ### ')
                        trade['status']='close'
                        if trade['live']:
                            self.mainebuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                    
                    elif datetime.datetime.now().time()>datetime.datetime.strptime(config['ExitTime'], '%H:%M').time() and config['Intraday']:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### Intraday EXIT HIT ### ')
                        trade['status']='close'
                        if trade['live']:
                            self.mainebuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                    
                    trade['exittime']=int(datetime.datetime.now().timestamp())                         
                    self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                    #print('hello5')
        except Exception as e:
            print(f"Error in EBUYEXIT: {e}")
            


    def OBUYEXIT(self,trade,Signal,exSignal):
        #if trade['side']=='CE':

        try:
            config=trade
            #print(trade)
            #print(' iam noting')
            #print(self.prices)
            trades=list(self.opositions_collection.find({'botcode':config['botcode'],'status':'open','user':trade['user']}))
            #print(trades)
            if len(trades)==0:
                self.strategy_collection.update_one({'botcode': trade['botcode'],'user':trade['user']}, {'$set': {'position':'out'} })
            
            for trade in trades:
                if trade is not None:

                    if config['decision']=='exitit':
                        trade['decision']='exitit'
                        config['decision']='intrade'
                    opppp=self.add_symbol_to_websocket(trade['optionname'])
                    if self.websocketretry >10:
                        print('websocket repair')
                        
                        self.add_symbol_to_websocket(trade['optionname'])
                        if trade['optionname'] in list(self.prices.keys()):
                            self.websocketretry=0
                    if trade['optionname'] not in list(self.prices.keys()):
                        self.websocketretry=self.websocketretry+1
                    
                    if opppp:
                        trade['status']='close'
                        config['position']='out'
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        #del trade['_id']
                             
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                            return True
                    if trade['optionname'] in list(self.prices.keys()):
                        pricesss=float(self.prices[trade['optionname']])
                    elif trade['optionname'] in list(self.sprices.keys()):
                        pricesss=float(self.sprices[trade['optionname']])
                    else:
                        pricesss=float(self.prices[trade['optionname']])
                    trade['current_price']=self.prices[trade['symbol']]
                    trade['optionexit']=pricesss
                    trade['pnl']=int((pricesss-trade['optionentry'])*trade['lot']*trade['optionlot'])
                    perlotpnl=int((pricesss-trade['optionentry'])*trade['optionlot'])

                    userr=trade['user']
                    #print(userr)
                    #print('hello')
                    rollover=datetime.datetime.strptime(trade['optionexpiry'], "%Y-%m-%d")-datetime.timedelta(days=config['DaysHead'])
                    rollover=str(rollover.date())
                    #print(userr)
                    if config['trail']==1:
                        if 'trail_stoploss' not in list(trade.keys()):
                            trade['trail_stoploss']=0
                        kti=config['trail_stoploss']*2
                        dti=int(perlotpnl/config['trail_stoploss'])

                        if perlotpnl>=kti and trade['trail_stoploss']==0:
                            
                            trade['trail_stoploss']=config['trail_stoploss']
                        elif perlotpnl>=kti and trade['trail_stoploss'] !=0:
                            fti=int(trade['trail_stoploss']/config['trail_stoploss'])
                            #if fti >1:
                            if (dti-fti) > 1:
                                trade['trail_stoploss']=trade['trail_stoploss']+config['trail_stoploss']
                    else:
                        trade['trail_stoploss']=0




                    if config['pct_point']:
                        ex=(trade['optionentry'])*(1+(config['tp']/100))
                        sl=(trade['optionentry'])*(1-(config['sl']/100))
                    else:
                        ex=(trade['optionentry'])+config['tp']
                        sl=(trade['optionentry'])-config['sl']


                    if (trade['exitcond']==Signal):
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### Exit HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']




                        if trade['live']:
                            self.mainbuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        #del trade['_id']
                             
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })

                    
                    elif (trade['pnl']>=(config['tp']*config['lot'])) and config['pnlexit_tpslexit']:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### PNL TP HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            self.mainbuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        #del trade['_id']
                             
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })

                    
                    elif (trade['pnl'] <= -(config['sl']*config['lot'])) and config['pnlexit_tpslexit']:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### PNL SL HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            self.mainbuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        #del trade['_id']
                             
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })

                    
                    elif trade['pnl'] >= (config['maxprofit']*config['lot']):
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### DAY MAXPROFIT TP HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            self.mainbuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        #del trade['_id']
                             
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })

                    
                    elif (trade['pnl'] <= -(config['maxloss']*config['lot'])):
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### DAY MAXLOSS SL HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            self.mainbuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        #del trade['_id']
                             
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    elif  (trade['pnl'] <= (trade['trail_stoploss']*config['lot'])) and trade['trail_stoploss']!=0 and config['trail']==1:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### DAY TRAIL SL HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']
                        if trade['live']:
                            self.mainbuyexit(trade,config)
                    elif (trade['optionexit']>ex) and not config['pnlexit_tpslexit']:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### TP HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            self.mainbuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        #del trade['_id']
                             
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })

                    
                    elif (trade['optionexit']<sl) and not config['pnlexit_tpslexit']:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### SL HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            self.mainbuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        #del trade['_id']
                             
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })

                    
                    elif trade['decision']=='exitit':
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### USER EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            self.mainbuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        #del trade['_id']
                             
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })

                    
                    elif config['status']=='paused':
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### BOT EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            self.mainbuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        #del trade['_id']
                             
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })

                    elif config['status']=='closed':
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### BOT EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            self.mainbuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        #del trade['_id']
                             
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })

                    
                    elif datetime.datetime.now().time()>datetime.datetime.strptime(config['ExitTime'], '%H:%M').time() and config['Intraday']:

                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### Intraday EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            self.mainbuyexit(trade,config)
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        #del trade['_id']
                             
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })

                    

                    elif datetime.datetime.now().time()>datetime.datetime.strptime(config['RolloverTime'], '%H:%M').time() and ((str(datetime.date.today())==trade['optionexpiry']) or (str(datetime.date.today())==rollover)):

                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### Option Expiry EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            self.mainbuyexit(trade,config)


                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        #del trade['_id']
                             
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                    trade['exittime']=int(datetime.datetime.now().timestamp())
                    #del trade['_id']
                         
                    self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                    if trade['status']=='close':
                        if config['Newsignal']:
                            config['timetowait']=int(datetime.datetime.now().timestamp())-1
                        else:
                            config['timetowait']=int(datetime.datetime.now().timestamp())+int((config['ttw']*60))
                        self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })

                    
                    #print('Cycle completed')
        except Exception as e:
            print(f"Error in OBUYEXIT: {e}")
    def FHOSELL(self,trade,OTYPE,Signal,temp):
        try:
            option,optionlot,optionexpiry,optiontoken=self.MainOptionSelect( trade['symbol'],OTYPE, temp['strike'],temp['expiry'])

            rollover1=datetime.datetime.strptime(str(optionexpiry)+' '+str(trade['RolloverTime']), "%Y-%m-%d %H:%M")
            if (datetime.datetime.now()+datetime.timedelta(days=trade['DaysHead']))>=rollover1:
                
                if 'Current Week' in temp['Expiry']:
                    temp['expiry']='Next Week'
                elif 'Current Month' in temp['Expiry']:
                    temp['expiry']='Next Month'

                option,optionlot,optionexpiry,optiontoken=self.MainOptionSelect(trade['symbol'],OTYPE, temp['strike'],temp['Expiry'])             


            self.add_symbol_to_websocket(str(option))
            #print(self.prices)
            trade['option']=str(option)
            exch='NFO'
            if trade['symbol'] in self.Mcxlist:
                exch='MCX'
            z=self.broker_collection.find_one({'user':trade['user']})
            if z['selectedbroker']=='aliceblue':
                instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['option'])


                if type(instrument)==dict:
                    
                    self.add_symbol_to_websocket(str(option))
                    ftok=exch+'|'+str(int(optiontoken))
                    self.add_to_websocket(ftok)
                    instrument = Instrument(exchange=exch, token=int(optiontoken), symbol=trade['symbol'], name=str(option), expiry='', lot_size=int(optionlot))
                    print(instrument)
            if self.websocketretry >10:
                

                #self.api.subscribe(self.subscribe_list)
                self.add_symbol_to_websocket(option)
                if option not in list(self.prices.keys()):
                    self.websocketretry=0
            if option not in list(self.prices.keys()):
                self.websocketretry=self.websocketretry+1

            if option in list(self.prices.keys()):
                pricesss=float(self.prices[option])
            elif option in list(self.sprices.keys()):
                pricesss=float(self.sprices[option])
            else:
                pricesss=float(self.prices[option])

            print('option price: {}'.format(str(pricesss)))
            
            
            if trade['live']:
                lot=trade['lot']
                if lot>20:
                    totalquant=[trade['slicing']]*int(lot/trade['slicing'])
                    if (lot%trade['slicing'])>0 :
                        totalquant.append(lot%trade['slicing'])
                    for quant in totalquant:
                        #place_trade('NFO',trade['EntryOption'], quant, 'sell')
                        z=self.broker_collection.find_one({'user':trade['user']})
                        if z['selectedbroker']=='shoonya':
                            ret = self.shoonya[trade['user']].place_order(buy_or_sell='S', product_type='M',
                                exchange=exch, tradingsymbol=option, 
                                quantity=int(optionlot)*int(quant), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                retention='DAY', remarks='my_order_001')
                        elif z['selectedbroker']=='aliceblue':
                            instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, option)
                            ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Sell ,
                                         instrument = instrument,
                                         quantity = int(optionlot)*int(quant),
                                         order_type = OrderType.Market,
                                         product_type =ProductType.Delivery,
                                         price = 0.0,
                                         trigger_price = None,
                                         stop_loss = None,
                                         square_off = None,
                                         trailing_sl = None,
                                         is_amo = False,
                                         order_tag='order1')

                else:
                    #place_trade('NFO',trade['EntryOption'], trade['Lot'], 'sell')
                    z=self.broker_collection.find_one({'user':trade['user']})
                    if z['selectedbroker']=='shoonya':
                        ret = self.shoonya[trade['user']].place_order(buy_or_sell='S', product_type='M',
                            exchange=exch, tradingsymbol=option, 
                            quantity=int(optionlot)*int(tempt['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                            retention='DAY', remarks='my_order_001')
                    elif z['selectedbroker']=='aliceblue':
                        instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, option)
                        ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Sell ,
                                     instrument = instrument,
                                     quantity = int(optionlot)*int(tempt['lot']),
                                     order_type = OrderType.Market,
                                     product_type =ProductType.Delivery,
                                     price = 0.0,
                                     trigger_price = None,
                                     stop_loss = None,
                                     square_off = None,
                                     trailing_sl = None,
                                     is_amo = False,
                                     order_tag='order1')

                print(ret)
            if option in list(self.prices.keys()):
                pricesss=float(self.prices[option])
            elif option in list(self.sprices.keys()):
                pricesss=float(self.sprices[option])
            else:
                pricesss=float(self.prices[option])

            #print('option price: {}'.format(str(pricesss)))
            pos={'user':str(trade['user']),'botname':trade['botname'],'time':int(datetime.datetime.now().timestamp()),'symbol':trade['symbol'],'entry_price':float(self.prices[trade['symbol']])
            ,'side':OTYPE,'status':"open",'pnl':0,'lot':trade['lot'],'initial_lot':trade['lot'],
            'optionentry':float(pricesss),'optionexit':float(pricesss),'optionlot':int(optionlot),'optionexpiry':str(optionexpiry),
            'optionname':str(option), 'pnlhalf':0,"decision":"intrade",'BSmode':False,'entrycond':Signal,'exitcond':self.oppocond(Signal),'entry_id':int(datetime.datetime.now().timestamp()),'live':trade['live'],
            'exch':exch,'current_price':float(self.prices[trade['symbol']]),'botcode':trade['botcode'],'optiontoken':int(optiontoken),'trail_stoploss':0,'futureprice':float(self.prices[(str(trade['symbol']+'-I'))])
            ,'template':temp}
            return pos
            #print(pos)
            #self.opositions_collection.insert_one(pos)
            #self.strategy_collection.update_one({'botcode': trade['botcode']}, {'$set': {'position':'in'} })
        except Exception as e:
            print(f"Error in FHOSELL: {e}")

            





    def OSELL(self,trade,OTYPE,Signal):
        try:
            option,optionlot,optionexpiry,optiontoken=self.MainOptionSelect( trade['symbol'],OTYPE, trade['strike'],trade['Expiry'])

            rollover1=datetime.datetime.strptime(str(optionexpiry)+' '+str(trade['RolloverTime']), "%Y-%m-%d %H:%M")
            if (datetime.datetime.now()+datetime.timedelta(days=trade['DaysHead']))>=rollover1:
                
                if 'Current Week' in trade['Expiry']:
                    trade['Expiry']='Next Week'
                elif 'Current Month' in trade['Expiry']:
                    trade['Expiry']='Next Month'

                option,optionlot,optionexpiry,optiontoken=self.MainOptionSelect(trade['symbol'],OTYPE, trade['strike'],trade['Expiry'])             


            self.add_symbol_to_websocket(str(option))
            #print(self.prices)
            trade['option']=str(option)
            exch='NFO'
            if trade['symbol'] in self.Mcxlist:
                exch='MCX'
            z=self.broker_collection.find_one({'user':trade['user']})
            if z['selectedbroker']=='aliceblue':
                instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['option'])


                if type(instrument)==dict:
                    
                    self.add_symbol_to_websocket(str(option))
                    ftok=exch+'|'+str(int(optiontoken))
                    self.add_to_websocket(ftok)
                    instrument = Instrument(exchange=exch, token=int(optiontoken), symbol=trade['symbol'], name=str(option), expiry='', lot_size=int(optionlot))
                    print(instrument)
            if self.websocketretry >10:
                

                #self.api.subscribe(self.subscribe_list)
                self.add_symbol_to_websocket(option)
                if option not in list(self.prices.keys()):
                    self.websocketretry=0
            if option not in list(self.prices.keys()):
                self.websocketretry=self.websocketretry+1

            if option in list(self.prices.keys()):
                pricesss=float(self.prices[option])
            elif option in list(self.sprices.keys()):
                pricesss=float(self.sprices[option])
            else:
                pricesss=float(self.prices[option])

            print('option price: {}'.format(str(pricesss)))
            
            
            if trade['live']:
                lot=trade['lot']
                if lot>20:
                    totalquant=[trade['slicing']]*int(lot/trade['slicing'])
                    if (lot%trade['slicing'])>0 :
                        totalquant.append(lot%trade['slicing'])
                    for quant in totalquant:
                        #place_trade('NFO',trade['EntryOption'], quant, 'sell')
                        z=self.broker_collection.find_one({'user':trade['user']})
                        if z['selectedbroker']=='shoonya':
                            ret = self.shoonya[trade['user']].place_order(buy_or_sell='S', product_type='M',
                                exchange=exch, tradingsymbol=option, 
                                quantity=int(optionlot)*int(quant), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                retention='DAY', remarks='my_order_001')
                        elif z['selectedbroker']=='aliceblue':
                            instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, option)
                            ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Sell ,
                                         instrument = instrument,
                                         quantity = int(optionlot)*int(quant),
                                         order_type = OrderType.Market,
                                         product_type =ProductType.Delivery,
                                         price = 0.0,
                                         trigger_price = None,
                                         stop_loss = None,
                                         square_off = None,
                                         trailing_sl = None,
                                         is_amo = False,
                                         order_tag='order1')

                else:
                    #place_trade('NFO',trade['EntryOption'], trade['Lot'], 'sell')
                    z=self.broker_collection.find_one({'user':trade['user']})
                    if z['selectedbroker']=='shoonya':
                        ret = self.shoonya[trade['user']].place_order(buy_or_sell='S', product_type='M',
                            exchange=exch, tradingsymbol=option, 
                            quantity=int(optionlot)*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                            retention='DAY', remarks='my_order_001')
                    elif z['selectedbroker']=='aliceblue':
                        instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, option)
                        ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Sell ,
                                     instrument = instrument,
                                     quantity = int(optionlot)*int(trade['lot']),
                                     order_type = OrderType.Market,
                                     product_type =ProductType.Delivery,
                                     price = 0.0,
                                     trigger_price = None,
                                     stop_loss = None,
                                     square_off = None,
                                     trailing_sl = None,
                                     is_amo = False,
                                     order_tag='order1')

                print(ret)
            if option in list(self.prices.keys()):
                pricesss=float(self.prices[option])
            elif option in list(self.sprices.keys()):
                pricesss=float(self.sprices[option])
            else:
                pricesss=float(self.prices[option])

            #print('option price: {}'.format(str(pricesss)))
            pos={'user':str(trade['user']),'botname':trade['botname'],'time':int(datetime.datetime.now().timestamp()),'symbol':trade['symbol'],'entry_price':float(self.prices[trade['symbol']])
            ,'side':OTYPE,'status':"open",'pnl':0,'lot':trade['lot'],'initial_lot':trade['lot'],
            'optionentry':float(pricesss),'optionexit':float(pricesss),'optionlot':int(optionlot),'optionexpiry':str(optionexpiry),
            'optionname':str(option), 'pnlhalf':0,"decision":"intrade",'BSmode':False,'entrycond':Signal,'exitcond':self.oppocond(Signal),'entry_id':int(datetime.datetime.now().timestamp()),'live':trade['live'],
            'exch':exch,'current_price':float(self.prices[trade['symbol']]),'botcode':trade['botcode'],'optiontoken':int(optiontoken),'trail_stoploss':0,'futureprice':float(self.prices[(str(trade['symbol']+'-I'))])}
            #print(pos)
            self.opositions_collection.insert_one(pos)
            self.strategy_collection.update_one({'botcode': trade['botcode']}, {'$set': {'position':'in'} })
        except Exception as e:
            print(f"Error in OSELL: {e}")


    def HOSELL(self,trade,OTYPE,Signal,mode='gg'):
        try:
            pos1=[]
            if mode.upper() == 'HEDGE':
                option,optionlot,optionexpiry,optiontoken=self.MainOptionSelect( trade['symbol'],OTYPE, -trade['hedgestrike'],trade['hedgeexpiry'])

                rollover1=datetime.datetime.strptime(str(optionexpiry)+' '+str(trade['RolloverTime']), "%Y-%m-%d %H:%M")
                if (datetime.datetime.now()+datetime.timedelta(days=trade['DaysHead']))>=rollover1:
                    
                    if 'Current Week' in trade['expiry']:
                        trade['expiry']='Next Week'
                    elif 'Current Month' in trade['expiry']:
                        trade['expiry']='Next Month'

                    option,optionlot,optionexpiry,optiontoken=self.MainOptionSelect(trade['symbol'],OTYPE, -trade['hedgestrike'],trade['hedgeexpiry'])             


                print('0')
                self.add_symbol_to_websocket(str(option))
                #print(self.prices)
                #trade['option']=str(option)
                exch='NFO'
                if trade['symbol'] in self.Mcxlist:
                    exch='MCX'
                z=self.broker_collection.find_one({'user':trade['user']})
                if z['selectedbroker']=='aliceblue':
                    instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['option'])


                    if type(instrument)==dict:
                        
                        self.add_symbol_to_websocket(str(option))
                        ftok=exch+'|'+str(int(optiontoken))
                        self.add_to_websocket(ftok)
                        instrument = Instrument(exchange=exch, token=int(optiontoken), symbol=trade['symbol'], name=str(option), expiry='', lot_size=int(optionlot))
                        print(instrument)
                if self.websocketretry >10:
                    

                    #self.api.subscribe(self.subscribe_list)
                    self.add_symbol_to_websocket(option)
                    if option not in list(self.prices.keys()):
                        self.websocketretry=0
                if option not in list(self.prices.keys()):
                    self.websocketretry=self.websocketretry+1

                if option in list(self.prices.keys()):
                    pricesss=float(self.prices[option])
                elif option in list(self.sprices.keys()):
                    pricesss=float(self.sprices[option])
                else:
                    pricesss=float(self.prices[option])

                print('2')
                print('option price: {}'.format(str(pricesss)))
                
                if trade['live']:
                    lot=trade['lot']
                    if lot>20:
                        totalquant=[trade['slicing']]*int(lot/trade['slicing'])
                        if (lot%trade['slicing'])>0 :
                            totalquant.append(lot%trade['slicing'])
                        for quant in totalquant:
                            #place_trade('NFO',trade['EntryOption'], quant, 'sell')
                            z=self.broker_collection.find_one({'user':trade['user']})
                            if z['selectedbroker']=='shoonya':
                                ret = self.shoonya[trade['user']].place_order(buy_or_sell='S', product_type='M',
                                    exchange=exch, tradingsymbol=option, 
                                    quantity=int(optionlot)*int(quant), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                    retention='DAY', remarks='my_order_001')
                            elif z['selectedbroker']=='aliceblue':
                                instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, option)
                                ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Sell ,
                                             instrument = instrument,
                                             quantity = int(optionlot)*int(quant),
                                             order_type = OrderType.Market,
                                             product_type =ProductType.Delivery,
                                             price = 0.0,
                                             trigger_price = None,
                                             stop_loss = None,
                                             square_off = None,
                                             trailing_sl = None,
                                             is_amo = False,
                                             order_tag='order1')

                    else:
                        #place_trade('NFO',trade['EntryOption'], trade['Lot'], 'sell')
                        z=self.broker_collection.find_one({'user':trade['user']})
                        if z['selectedbroker']=='shoonya':
                            ret = self.shoonya[trade['user']].place_order(buy_or_sell='S', product_type='M',
                                exchange=exch, tradingsymbol=option, 
                                quantity=int(optionlot)*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                retention='DAY', remarks='my_order_001')
                        elif z['selectedbroker']=='aliceblue':
                            instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, option)
                            ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Sell ,
                                         instrument = instrument,
                                         quantity = int(optionlot)*int(trade['lot']),
                                         order_type = OrderType.Market,
                                         product_type =ProductType.Delivery,
                                         price = 0.0,
                                         trigger_price = None,
                                         stop_loss = None,
                                         square_off = None,
                                         trailing_sl = None,
                                         is_amo = False,
                                         order_tag='order1')


                    print(ret)
                if option in list(self.prices.keys()):
                    pricesss=float(self.prices[option])
                elif option in list(self.sprices.keys()):
                    pricesss=float(self.sprices[option])
                else:
                    pricesss=float(self.prices[option])

                #print('option price: {}'.format(str(pricesss)))
                pos={'user':str(trade['user']),'botname':trade['botname'],'time':int(datetime.datetime.now().timestamp()),'symbol':trade['symbol'],'entry_price':float(self.prices[trade['symbol']])
                ,'side':OTYPE,'status':"open",'pnl':0,'lot':trade['lot'],'initial_lot':trade['lot'],
                'optionentry':float(pricesss),'optionexit':float(pricesss),'optionlot':int(optionlot),'optionexpiry':str(optionexpiry),
                'optionname':str(option), 'pnlhalf':0,"decision":"intrade",'BSmode':False,'entrycond':Signal,'exitcond':self.oppocond(Signal),'entry_id':int(datetime.datetime.now().timestamp()),'live':trade['live'],
                'exch':exch,'current_price':float(self.prices[trade['symbol']]),'botcode':trade['botcode'],'optiontoken':int(optiontoken),'trail_stoploss':0,'futureprice':float(self.prices[(str(trade['symbol']+'-I'))])}
                return pos
            else:
                option,optionlot,optionexpiry,optiontoken=self.MainOptionSelect( trade['symbol'],OTYPE, trade['strike'],trade['expiry'])

                rollover1=datetime.datetime.strptime(str(optionexpiry)+' '+str(trade['RolloverTime']), "%Y-%m-%d %H:%M")
                if (datetime.datetime.now()+datetime.timedelta(days=trade['DaysHead']))>=rollover1:
                    
                    if 'Current Week' in trade['expiry']:
                        trade['Expiry']='Next Week'
                    elif 'Current Month' in trade['expiry']:
                        trade['Expiry']='Next Month'

                    option,optionlot,optionexpiry,optiontoken=self.MainOptionSelect(trade['symbol'],OTYPE, trade['strike'],trade['expiry'])             


                self.add_symbol_to_websocket(str(option))
                #print(self.prices)
                trade['option']=str(option)
                exch='NFO'
                if trade['symbol'] in self.Mcxlist:
                    exch='MCX'
                z=self.broker_collection.find_one({'user':trade['user']})
                if z['selectedbroker']=='aliceblue':
                    instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, trade['option'])


                    if type(instrument)==dict:
                        
                        self.add_symbol_to_websocket(str(option))
                        ftok=exch+'|'+str(int(optiontoken))
                        self.add_to_websocket(ftok)
                        instrument = Instrument(exchange=exch, token=int(optiontoken), symbol=trade['symbol'], name=str(option), expiry='', lot_size=int(optionlot))
                        print(instrument)
                if self.websocketretry >10:
                    

                    #self.api.subscribe(self.subscribe_list)
                    self.add_symbol_to_websocket(option)
                    if option not in list(self.prices.keys()):
                        self.websocketretry=0
                if option not in list(self.prices.keys()):
                    self.websocketretry=self.websocketretry+1

                if option in list(self.prices.keys()):
                    pricesss=float(self.prices[option])
                elif option in list(self.sprices.keys()):
                    pricesss=float(self.sprices[option])
                else:
                    pricesss=float(self.prices[option])

                print('option price: {}'.format(str(pricesss)))
                #
                
                if trade['live']:
                    lot=trade['lot']
                    if lot>20:
                        totalquant=[trade['slicing']]*int(lot/trade['slicing'])
                        if (lot%trade['slicing'])>0 :
                            totalquant.append(lot%trade['slicing'])
                        for quant in totalquant:
                            #place_trade('NFO',trade['EntryOption'], quant, 'sell')
                            z=self.broker_collection.find_one({'user':trade['user']})
                            if z['selectedbroker']=='shoonya':
                                ret = self.shoonya[trade['user']].place_order(buy_or_sell='S', product_type='M',
                                    exchange=exch, tradingsymbol=option, 
                                    quantity=int(optionlot)*int(quant), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                    retention='DAY', remarks='my_order_001')
                            elif z['selectedbroker']=='aliceblue':
                                instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, option)
                                ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Sell ,
                                             instrument = instrument,
                                             quantity = int(optionlot)*int(quant),
                                             order_type = OrderType.Market,
                                             product_type =ProductType.Delivery,
                                             price = 0.0,
                                             trigger_price = None,
                                             stop_loss = None,
                                             square_off = None,
                                             trailing_sl = None,
                                             is_amo = False,
                                             order_tag='order1')

                    else:
                        #place_trade('NFO',trade['EntryOption'], trade['Lot'], 'sell')
                        z=self.broker_collection.find_one({'user':trade['user']})
                        if z['selectedbroker']=='shoonya':
                            ret = self.shoonya[trade['user']].place_order(buy_or_sell='S', product_type='M',
                                exchange=exch, tradingsymbol=option, 
                                quantity=int(optionlot)*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                                retention='DAY', remarks='my_order_001')
                        elif z['selectedbroker']=='aliceblue':
                            instrument=self.alice[trade['user']].get_instrument_by_symbol(exch, option)
                            ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Sell ,
                                         instrument = instrument,
                                         quantity = int(optionlot)*int(trade['lot']),
                                         order_type = OrderType.Market,
                                         product_type =ProductType.Delivery,
                                         price = 0.0,
                                         trigger_price = None,
                                         stop_loss = None,
                                         square_off = None,
                                         trailing_sl = None,
                                         is_amo = False,
                                         order_tag='order1')

                    print(ret)
                if option in list(self.prices.keys()):
                    pricesss=float(self.prices[option])
                elif option in list(self.sprices.keys()):
                    pricesss=float(self.sprices[option])
                else:
                    pricesss=float(self.prices[option])

                #print('option price: {}'.format(str(pricesss)))
                pos={'user':str(trade['user']),'botname':trade['botname'],'time':int(datetime.datetime.now().timestamp()),'symbol':trade['symbol'],'entry_price':float(self.prices[trade['symbol']])
                ,'side':OTYPE,'status':"open",'pnl':0,'lot':trade['lot'],'initial_lot':trade['lot'],
                'optionentry':float(pricesss),'optionexit':float(pricesss),'optionlot':int(optionlot),'optionexpiry':str(optionexpiry),
                'optionname':str(option), 'pnlhalf':0,"decision":"intrade",'BSmode':False,'entrycond':Signal,'exitcond':self.oppocond(Signal),'entry_id':int(datetime.datetime.now().timestamp()),'live':trade['live'],
                'exch':exch,'current_price':float(self.prices[trade['symbol']]),'botcode':trade['botcode'],'optiontoken':int(optiontoken),'trail_stoploss':0,'futureprice':float(self.prices[(str(trade['symbol']+'-I'))]),
                'Hedgepairs':pos1}
                #print(pos)
                return pos
            #self.opositions_collection.insert_one(pos)
            #self.strategy_collection.update_one({'botcode': trade['botcode']}, {'$set': {'position':'in'} })
        except Exception as e:
            print(f"Error in HOSELL: {e}")



    def FEXIT(self,trade,Signal):
        #if trade['side']=='CE':
        try:
            config=trade
            #print(self.prices)
            #print(config)
            trades=list(self.opositions_collection.find({'botcode':config['botcode'],'status':'open','user':trade['user']}))
            #print(trades)
            if len(trades)==0:
                self.strategy_collection.update_one({'botcode': trade['botcode'],'user':trade['user']}, {'$set': {'position':'out'} })

            for trade in trades:
                #print('i am not none')
                if trade is not None:
                    self.add_symbol_to_websocket(trade['optionname'])
                    
                    if trade['optionname'] in list(self.prices.keys()):
                        trade['current_price']=self.prices[trade['optionname']]
                        trade['optionexit']=self.prices[trade['optionname']]
                    elif trade['optionname'] in list(self.sprices.keys()):
                        trade['current_price']=self.sprices[trade['optionname']]
                        trade['optionexit']=self.sprices[trade['optionname']]
                    else:
                        trade['current_price']=self.prices[trade['symbol']]
                        trade['optionexit']=self.prices[trade['symbol']]
                    #print(trade)
                    perlotpnl=0
                    if 'SELL' == trade['side']:
                        trade['pnl']=int((trade['optionentry']-trade['optionexit'])*trade['lot']*trade['optionlot'])
                        perlotpnl=int((trade['optionentry']-trade['optionexit'])*trade['optionlot'])
                    else:
                        trade['pnl']=int((trade['optionexit']-trade['optionentry'])*trade['lot']*trade['optionlot'])
                        perlotpnl=int((trade['optionexit']-trade['optionentry'])*trade['optionlot'])
                    userr=trade['user']
                    rollover=datetime.datetime.strptime(trade['optionexpiry'], "%Y-%m-%d")-datetime.timedelta(days=config['DaysHead'])
                    rollover=str(rollover.date())
                    if config['trail']==1:
                        if 'trail_stoploss' not in list(trade.keys()):
                            trade['trail_stoploss']=0
                        kti=config['trail_stoploss']*2
                        dti=int(perlotpnl/config['trail_stoploss'])

                        if perlotpnl>=kti and trade['trail_stoploss']==0:
                            
                            trade['trail_stoploss']=config['trail_stoploss']
                        elif perlotpnl>=kti and trade['trail_stoploss'] !=0:
                            fti=int(trade['trail_stoploss']/config['trail_stoploss'])
                            #if fti >1:
                            if (dti-fti) > 1:
                                trade['trail_stoploss']=trade['trail_stoploss']+config['trail_stoploss']
                    else:
                        trade['trail_stoploss']=0

                    if config['pct_point']:
                        if trade['side']=='BUY':
                            ex=(trade['optionentry'])*(1+(config['tp']/100))
                            sl=(trade['optionentry'])*(1-(config['sl']/100))
                        else:
                            ex=(trade['optionentry'])*(1-(config['tp']/100))
                            sl=(trade['optionentry'])*(1+(config['sl']/100))
                    else:
                        if trade['side']=='BUY':

                            ex=(trade['optionentry'])+config['tp']
                            sl=(trade['optionentry'])-config['sl']
                        else:
                            ex=(trade['optionentry'])-config['tp']
                            sl=(trade['optionentry'])+config['sl']
                    if (trade['exitcond']==Signal):
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### Exit HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                            #print(ret)
                    elif (trade['pnl']>=(config['tp']*config['lot'])) and config['pnlexit_tpslexit']:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### PNL TP HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                    elif (trade['pnl'] <= -(config['sl']*config['lot'])) and config['pnlexit_tpslexit']:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### PNL SL HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)                    
                    elif trade['pnl'] >= (config['maxprofit']*config['lot']):
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### DAY MAXPROFIT TP HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                    elif (trade['pnl'] <= -(config['maxloss']*config['lot'])):
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### DAY MAXLOSS SL HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                    elif  (trade['pnl'] <= (trade['trail_stoploss']*config['lot'])) and trade['trail_stoploss']!=0 and config['trail']==1:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### DAY TRAIL SL HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)

                    elif (trade['optionexit']>ex) and not config['pnlexit_tpslexit']:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### TP HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                    elif (trade['optionexit']<sl) and not config['pnlexit_tpslexit']:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### SL HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                    elif trade['decision']=='exitit':
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### USER EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                    elif config['status']=='paused':
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### BOT EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                    elif config['status']=='closed':
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### BOT EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)
                    elif datetime.datetime.now().time()>datetime.datetime.strptime(config['ExitTime'], '%H:%M').time() and config['Intraday']:

                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### Intraday EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)

                    elif datetime.datetime.now().time()>datetime.datetime.strptime(config['RolloverTime'], '%H:%M').time() and ((str(datetime.date.today())==trade['optionexpiry']) or (str(datetime.date.today())==rollover)):

                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### Option Expiry EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            if trade['side']=='BUY':
                                self.mainbuyexit(trade,config)
                            else:
                                self.mainsellexit(trade,config)

                    trade['exittime']=int(datetime.datetime.now().timestamp())
                    #del trade['_id']
                    
                    self.opositions_collection.update_one({'_id':trade['_id'],'entry_id': trade['entry_id']}, {'$set': trade })
                del config['_id']
                if trade['status']=='close':
                    if config['Newsignal']:
                        config['timetowait']=int(datetime.datetime.now().timestamp())-1
                    else:
                        config['timetowait']=int(datetime.datetime.now().timestamp())+int((config['ttw']*60))
                    self.strategy_collection.update_one({'botcode': trade['botcode'],'user':trade['user']}, {'$set': config })
                #print('Cycle completed')
        except Exception as e:
            print(f"Error in FEXIT: {e}")
    

    def OSELLEXIT(self,trade,Signal,exSignal):
        #if trade['side']=='CE':
        try:
            config=trade
            #print(self.prices)
            trades=list(self.opositions_collection.find({'botcode':config['botcode'],'status':'open','user':trade['user']}))
            #print(trade)
            if len(trades)==0:
                self.strategy_collection.update_one({'botcode': trade['botcode'],'user':trade['user']}, {'$set': {'position':'out'} })

            for trade in trades:

                if trade is not None:
                    opppp=self.add_symbol_to_websocket(trade['optionname'])
                    if self.websocketretry >10:
                        

                        #self.api.subscribe(self.subscribe_list)
                        self.add_symbol_to_websocket(trade['optionname'])
                        if trade['optionname'] in list(self.prices.keys()):
                            self.websocketretry=0
                    if trade['optionname'] not in list(self.prices.keys()):
                        self.websocketretry=self.websocketretry+1
                    if opppp:
                        trade['status']='close'
                        config['position']='out'
                        trade['exittime']=int(datetime.datetime.now().timestamp())
                        #del trade['_id']
                             
                        self.opositions_collection.update_one({'_id':trade['_id']}, {'$set': trade })
                        if trade['status']=='close':
                            self.strategy_collection.update_one({'_id':config['_id']}, {'$set': config })
                            return True

                    if trade['optionname'] in list(self.prices.keys()):
                        pricesss=float(self.prices[trade['optionname']])
                    elif trade['optionname'] in list(self.sprices.keys()):
                        pricesss=float(self.sprices[trade['optionname']])
                    else:
                        pricesss=float(self.prices[trade['optionname']])
                    trade['current_price']=self.prices[trade['symbol']]
                    trade['optionexit']=pricesss
                    trade['pnl']=int((trade['optionentry']-pricesss)*trade['lot']*trade['optionlot'])
                    perlotpnl=int((trade['optionentry']-trade['optionexit'])*trade['optionlot'])
                    userr=trade['user']
                    rollover=datetime.datetime.strptime(trade['optionexpiry'], "%Y-%m-%d")-datetime.timedelta(days=config['DaysHead'])
                    rollover=str(rollover.date())
                    #print(userr)
                    if config['trail']==1:
                        if 'trail_stoploss' not in list(trade.keys()):
                            trade['trail_stoploss']=0
                        kti=config['trail_stoploss']*2
                        dti=int(perlotpnl/config['trail_stoploss'])

                        if perlotpnl>=kti and trade['trail_stoploss']==0:
                            
                            trade['trail_stoploss']=config['trail_stoploss']
                        elif perlotpnl>=kti and trade['trail_stoploss'] !=0:
                            fti=int(trade['trail_stoploss']/config['trail_stoploss'])
                            #if fti >1:
                            if (dti-fti) > 1:
                                trade['trail_stoploss']=trade['trail_stoploss']+config['trail_stoploss']
                    else:
                        trade['trail_stoploss']=0




                    if config['pct_point']:
                        ex=(trade['optionentry'])*(1+(config['tp']/100))
                        sl=(trade['optionentry'])*(1-(config['sl']/100))
                    else:
                        ex=(trade['optionentry'])+config['tp']
                        sl=(trade['optionentry'])-config['sl']
                    if (trade['exitcond']==exSignal):
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### Exit HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']




                        if trade['live']:
                            self.mainsellexit(trade,config)
                            #print(ret)
                    elif (trade['pnl']>=(config['tp']*config['lot'])) and config['pnlexit_tpslexit']:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### PNL TP HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            self.mainsellexit(trade,config)
                    elif (trade['pnl'] <= -(config['sl']*config['lot'])) and config['pnlexit_tpslexit']:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### PNL SL HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            self.mainsellexit(trade,config)
                    elif trade['pnl'] >= (config['maxprofit']*config['lot']):
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### DAY MAXPROFIT TP HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            
                            self.mainsellexit(trade,config)
                    elif (trade['pnl'] <= -(config['maxloss']*config['lot'])):
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### DAY MAXLOSS SL HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            self.mainsellexit(trade,config)
                    elif  (trade['pnl'] <= (trade['trail_stoploss']*config['lot'])) and trade['trail_stoploss']!=0 and config['trail']==1:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### DAY TRAIL SL HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            self.mainsellexit(trade,config)
                    elif (trade['optionexit']>ex) and not config['pnlexit_tpslexit']:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### TP HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            self.mainsellexit(trade,config)
                    elif (trade['optionexit']<sl) and not config['pnlexit_tpslexit']:
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### SL HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            self.mainsellexit(trade,config)
                    elif trade['decision']=='exitit':
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### USER EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            self.mainsellexit(trade,config)
                    elif config['status']=='paused':
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### BOT EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            self.mainsellexit(trade,config)
                    elif config['status']=='closed':
                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### BOT EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            self.mainsellexit(trade,config)
                    elif datetime.datetime.now().time()>datetime.datetime.strptime(config['ExitTime'], '%H:%M').time() and config['Intraday']:

                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### Intraday EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']

                        if trade['live']:
                            self.mainsellexit(trade,config)

                    elif datetime.datetime.now().time()>datetime.datetime.strptime(config['RolloverTime'], '%H:%M').time() and ((str(datetime.date.today())==trade['optionexpiry']) or (str(datetime.date.today())==rollover)):

                        print(f'{str(datetime.datetime.now())} :: {userr} :: ### Option Expiry EXIT HIT ### ')
                        #trade['lot']=0
                        trade['status']='close'
                        config['position']='out'
                        if trade['pnl']< 0 and config['FixedLot']=='Doubling':
                            config['lot']=config['lot']+config['lot']
                        elif trade['pnl']< 0 and config['FixedLot']=='FixedLot':
                            config['lot']=(config['lot'])
                        elif trade['pnl']< 0 and config['FixedLot']=='Steps':
                            config['lot']=config['lot']+config['stepvalue']
                        elif trade['pnl']>0:
                            config['lot']=config['initiallot']
                        if trade['live']:
                            self.mainsellexit(trade,config)
                    trade['exittime']=int(datetime.datetime.now().timestamp())
                    self.opositions_collection.update_one({'_id':trade['_id'],'entry_id': trade['entry_id']}, {'$set': trade })
                del config['_id']
                if trade['status']=='close':
                    if config['Newsignal']:
                        config['timetowait']=int(datetime.datetime.now().timestamp())-1
                    else:
                        config['timetowait']=int(datetime.datetime.now().timestamp())+int((config['ttw']*60))
                    self.strategy_collection.update_one({'botcode': trade['botcode'],'user':trade['user']}, {'$set': config })
                #print('Cycle completed')
        except Exception as e:
            print(f"Error in OSELLEXIT: {e}")
    

    def _ABcontracts(self):
        Nse=pd.read_csv('https://v2api.aliceblueonline.com/restpy/static/contract_master/NSE.csv')
        Cds=pd.read_csv('https://v2api.aliceblueonline.com/restpy/static/contract_master/CDS.csv')
        Mcx=pd.read_csv('https://v2api.aliceblueonline.com/restpy/static/contract_master/MCX.csv')
        Nfo=pd.read_csv('https://v2api.aliceblueonline.com/restpy/static/contract_master/NFO.csv')

        return Nse,Cds,Mcx,Nfo


    def mainebuyexit(self,trade,config):
        z=self.broker_collection.find_one({'user':trade['user']})
        if z['selectedbroker']=='aliceblue':
            instrument=self.alice[trade['user']].get_instrument_by_symbol(trade['exch'], trade['optionname'])
            if type(instrument)==dict:
                #token=self.symbol_to_token(trade['optionname'])
                instrument = Instrument(exchange=trade['exch'], token=int(self.tok_symbols[trade['optionname']][4:]), symbol=trade['symbol'], name=trade['optionname'], expiry='', lot_size=trade['optionlot'])
                #instrument=self.alice[trade['user']].get_instrument_by_token(exch,token)

        lot=trade['lot']

        pos=ProductType.Delivery
        pos1='C'
        if config['positiontype']=='Equity':
            pos=ProductType.Intraday
            pos1='I'
        if config['positiontype'] in ['Future','Equity']:
            trans = TransactionType.Sell if trade['side'] == 'BUY' else TransactionType.Buy

            trans1 = 'S' if trade['side'] == 'BUY' else 'B'
        else:
            trans=TransactionType.Sell
            trans1='S'
            

        #z=self.broker_collection.find_one({'user':trade['user']})
        if z['selectedbroker']=='shoonya':
            ret = self.shoonya[trade['user']].place_order(buy_or_sell=trans1, product_type=pos1,
                exchange=trade['exch'], tradingsymbol=trade['optionname'], 
                quantity=int(trade['optionlot'])*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                retention='DAY', remarks='my_order_001')
        elif z['selectedbroker']=='aliceblue':
            instrument=self.alice[trade['user']].get_instrument_by_symbol(trade['exch'], trade['optionname'])
            ret=self.alice[trade['user']].place_order(transaction_type =trans ,
                         instrument = instrument,
                         quantity = int(trade['optionlot'])*int(trade['lot']),
                         order_type = OrderType.Market,
                         product_type =pos,
                         price = 0.0,
                         trigger_price = None,
                         stop_loss = None,
                         square_off = None,
                         trailing_sl = None,
                         is_amo = False,
                             order_tag='order1')
        print(ret)
    def mainsplitbuyexit(self,trade,config):

        z=self.broker_collection.find_one({'user':trade['user']})
        if z['selectedbroker']=='aliceblue':
            instrument=self.alice[trade['user']].get_instrument_by_symbol(trade['exch'], trade['optionname'])
            if type(instrument)==dict:
                #token=self.symbol_to_token(trade['optionname'])
                instrument = Instrument(exchange=trade['exch'], token=int(self.tok_symbols[trade['optionname']][4:]), symbol=trade['symbol'], name=trade['optionname'], expiry='', lot_size=trade['optionlot'])
                #instrument=self.alice[trade['user']].get_instrument_by_token(exch,token)

        lot=trade['lot']
        trans=TransactionType.Sell
        trans1='S'
        pos=ProductType.Delivery
        pos1='M'
        #z=self.broker_collection.find_one({'user':trade['user']})
        if z['selectedbroker']=='shoonya':
            print('rtrtrtrtrtrtrtrtrtrtrtrtrtrtrty')
            ret = self.shoonya[trade['user']].place_order(buy_or_sell=trans1, product_type=pos1,
                exchange=trade['exch'], tradingsymbol=trade['optionname'], 
                quantity=int(trade['optionlot'])*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                retention='DAY', remarks='my_order_001')
        elif z['selectedbroker']=='aliceblue':
            instrument=self.alice[trade['user']].get_instrument_by_symbol(trade['exch'], trade['optionname'])
            ret=self.alice[trade['user']].place_order(transaction_type =trans ,
                         instrument = instrument,
                         quantity = int(trade['optionlot'])*int(trade['lot']),
                         order_type = OrderType.Market,
                         product_type =pos,
                         price = 0.0,
                         trigger_price = None,
                         stop_loss = None,
                         square_off = None,
                         trailing_sl = None,
                         is_amo = False,
                             order_tag='order1')
        print(ret)
    def mainsplitsellexit(self,trade,config):

        z=self.broker_collection.find_one({'user':trade['user']})
        if z['selectedbroker']=='aliceblue':
            instrument=self.alice[trade['user']].get_instrument_by_symbol(trade['exch'], trade['optionname'])
            if type(instrument)==dict:
                #token=self.symbol_to_token(trade['optionname'])
                instrument = Instrument(exchange=trade['exch'], token=int(self.tok_symbols[trade['optionname']][4:]), symbol=trade['symbol'], name=trade['optionname'], expiry='', lot_size=trade['optionlot'])
                #instrument=self.alice[trade['user']].get_instrument_by_token(exch,token)

        lot=trade['lot']
        trans=TransactionType.Buy
        pos=ProductType.Delivery
        trans1='B'
        pos1='M'
        #z=self.broker_collection.find_one({'user':trade['user']})
        if z['selectedbroker']=='shoonya':
            ret = self.shoonya[trade['user']].place_order(buy_or_sell=trans1, product_type=pos1,
                exchange=trade['exch'], tradingsymbol=trade['optionname'], 
                quantity=int(trade['optionlot'])*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                retention='DAY', remarks='my_order_001')
        elif z['selectedbroker']=='aliceblue':
            instrument=self.alice[trade['user']].get_instrument_by_symbol(trade['exch'], trade['optionname'])
            ret=self.alice[trade['user']].place_order(transaction_type =trans ,
                         instrument = instrument,
                         quantity = int(trade['optionlot'])*int(trade['lot']),
                         order_type = OrderType.Market,
                         product_type =pos,
                         price = 0.0,
                         trigger_price = None,
                         stop_loss = None,
                         square_off = None,
                         trailing_sl = None,
                         is_amo = False,
                             order_tag='order1')
        print(ret)
    def mainbuyexit(self,trade,config):
        z=self.broker_collection.find_one({'user':trade['user']})
        if z['selectedbroker']=='aliceblue':
            instrument=self.alice[trade['user']].get_instrument_by_symbol(trade['exch'], trade['optionname'])
            if type(instrument)==dict:
                #token=self.symbol_to_token(trade['optionname'])
                instrument = Instrument(exchange=trade['exch'], token=int(self.tok_symbols[trade['optionname']][4:]), symbol=trade['symbol'], name=trade['optionname'], expiry='', lot_size=trade['optionlot'])
                #instrument=self.alice[trade['user']].get_instrument_by_token(exch,token)
        lot=trade['lot']
        if lot>20:
            totalquant=[config['slicing']]*int(lot/config['slicing'])
            if (lot%config['slicing'])>0 :
                totalquant.append(lot%config['slicing'])
            for quant in totalquant:
                #place_trade('NFO',trade['EntryOption'], quant, 'sell')

                
                if z['selectedbroker']=='shoonya':
                    print('fdojonnn')
                    ret = self.shoonya[trade['user']].place_order(buy_or_sell='S', product_type='M',
                        exchange=trade['exch'], tradingsymbol=trade['optionname'], 
                        quantity=int(trade['optionlot'])*int(quant), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                        retention='DAY', remarks='my_order_001')
                elif z['selectedbroker']=='aliceblue':
                    instrument=self.alice[trade['user']].get_instrument_by_symbol(trade['exch'], trade['optionname'])
                    ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Sell,
                                 instrument = instrument,
                                 quantity = int(trade['optionlot'])*int(quant),
                                 order_type = OrderType.Market,
                                 product_type =ProductType.Delivery,
                                 price = 0.0,
                                 trigger_price = None,
                                 stop_loss = None,
                                 square_off = None,
                                 trailing_sl = None,
                                 is_amo = False,
                                     order_tag='order1')
                

        else:
            #place_trade('NFO',trade['EntryOption'], trade['Lot'], 'sell')
            print('gggggggggggggggggggghhhhhhhhhhhhhhhhhhhhhhhhhhhhhhhhhhhhhhhiiiiiiiiiiiiiiiiii')
            #z=self.broker_collection.find_one({'user':trade['user']})
            if z['selectedbroker']=='shoonya':
                print('fdojonnn')
                ret = self.shoonya[trade['user']].place_order(buy_or_sell='S', product_type='M',
                    exchange=trade['exch'], tradingsymbol=trade['optionname'], 
                    quantity=int(trade['optionlot'])*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                    retention='DAY', remarks='my_order_001')
            elif z['selectedbroker']=='aliceblue':
                instrument=self.alice[trade['user']].get_instrument_by_symbol(trade['exch'], trade['optionname'])
                ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Sell,
                             instrument = instrument,
                             quantity = int(trade['optionlot'])*int(trade['lot']),
                             order_type = OrderType.Market,
                             product_type =ProductType.Delivery,
                             price = 0.0,
                             trigger_price = None,
                             stop_loss = None,
                             square_off = None,
                             trailing_sl = None,
                             is_amo = False,
                                 order_tag='order1')
            print(ret)
            

    def mainsellexit(self,trade,config):
        z=self.broker_collection.find_one({'user':trade['user']})
        if z['selectedbroker']=='aliceblue':
            instrument=self.alice[trade['user']].get_instrument_by_symbol(trade['exch'], trade['optionname'])
            if type(instrument)==dict:
                #token=self.symbol_to_token(trade['optionname'])
                instrument = Instrument(exchange=trade['exch'], token=int(self.tok_symbols[trade['optionname']][4:]), symbol=trade['symbol'], name=trade['optionname'], expiry='', lot_size=trade['optionlot'])
                #instrument=self.alice[trade['user']].get_instrument_by_token(exch,token)

        lot=trade['lot']
        if lot>20:
            totalquant=[config['slicing']]*int(lot/config['slicing'])
            if (lot%config['slicing'])>0 :
                totalquant.append(lot%config['slicing'])
            for quant in totalquant:
                #place_trade('NFO',trade['EntryOption'], quant, 'sell')

                if z['selectedbroker']=='shoonya':
                    ret = self.shoonya[trade['user']].place_order(buy_or_sell='B', product_type='M',
                        exchange=trade['exch'], tradingsymbol=trade['optionname'], 
                        quantity=int(trade['optionlot'])*int(quant), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                        retention='DAY', remarks='my_order_001')
                elif z['selectedbroker']=='aliceblue':
                    instrument=self.alice[trade['user']].get_instrument_by_symbol(trade['exch'], trade['optionname'])
                    ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Buy,
                                 instrument = instrument,
                                 quantity = int(trade['optionlot'])*int(quant),
                                 order_type = OrderType.Market,
                                 product_type =ProductType.Delivery,
                                 price = 0.0,
                                 trigger_price = None,
                                 stop_loss = None,
                                 square_off = None,
                                 trailing_sl = None,
                                 is_amo = False,
                                     order_tag='order1')
                

        else:
            #place_trade('NFO',trade['EntryOption'], trade['Lot'], 'sell')
            #z=self.broker_collection.find_one({'user':trade['user']})
            if z['selectedbroker']=='shoonya':
                ret = self.shoonya[trade['user']].place_order(buy_or_sell='B', product_type='M',
                    exchange=trade['exch'], tradingsymbol=trade['optionname'], 
                    quantity=int(trade['optionlot'])*int(trade['lot']), discloseqty=0,price_type='MKT', price=0, trigger_price=0,
                    retention='DAY', remarks='my_order_001')
            elif z['selectedbroker']=='aliceblue':
                instrument=self.alice[trade['user']].get_instrument_by_symbol(trade['exch'], trade['optionname'])
                ret=self.alice[trade['user']].place_order(transaction_type =TransactionType.Buy,
                             instrument = instrument,
                             quantity = int(trade['optionlot'])*int(trade['lot']),
                             order_type = OrderType.Market,
                             product_type =ProductType.Delivery,
                             price = 0.0,
                             trigger_price = None,
                             stop_loss = None,
                             square_off = None,
                             trailing_sl = None,
                             is_amo = False,
                                 order_tag='order1')
            print(ret)
            
        
    def _isholiday(self):
        if datetime.date.today().strftime('%A') not in ['Saturday', 'Sunday']:
            return True
        return False

    def _add_log(self, msg: str):
        logger.info("%s", msg)
        self.logs.append({"log": msg, "displayed": False})

    def optionchain(self, exch, option, strike, count=10):
        ret = self.api.get_option_chain(exchange=exch, tradingsymbol=option,
                                        strikeprice=strike, count=count)
        # print(ret)
        return ret

    def inmkttime(self, symbol):
        if symbol in self.Nselist:
            return self.Markettime['NSE']['start'], self.Markettime['NSE']['end']
        elif symbol in self.Nfolist:
            return self.Markettime['NFO']['start'], self.Markettime['NFO']['end']
        elif symbol in self.Cdslist:
            return self.Markettime['CDS']['start'], self.Markettime['CDS']['end']
        elif symbol in self.Mcxlist:
            return self.Markettime['MCX']['start'], self.Markettime['MCX']['end']

    def add_to_websocket(self, token):
        if type(token) == str:
            self.subscribe_list.append(token)
            #self.api.subscribe(token)
        elif type(token) == list:
            self.subscribe_list.extend(token)
            #self.api.subscribe(token)
        else:
            print('')
    def add_to_swebsocket(self, token):
        if type(token) == str:
            self.subscribe_slist.append(token)
            self.updatelist=True
            #self.api.subscribe(token)
        elif type(token) == list:
            self.subscribe_slist.extend(token)
            self.updatelist=True
            #self.api.subscribe(token)
        else:
            print('')

    
    def hist(self, symbol, tf="1", initial=True):
        
            #try:
            #if symbol not in  list(self.dataframes.keys()):
            #    self.dataframes[symbol]=[]
            #if len(self.dataframes[symbol])<10:
            #print(self.lastupdates)
            if symbol not in list(self.lastupdates.keys()):
                self.lastupdates[symbol]=(datetime.datetime.now() - datetime.timedelta(minutes=5)).strftime('%d-%m-%Y %H:%M:%S')
            if pd.to_datetime(datetime.datetime.now()) > (pd.to_datetime(self.lastupdates[symbol],format='%d-%m-%Y %H:%M:%S') + pd.to_timedelta(2, unit='minute')):
                if initial:
                    lastBusDay = datetime.datetime.today() - datetime.timedelta(days=45)
                    lastBusDay = lastBusDay.replace(hour=9, minute=15, second=0, microsecond=0)
                    nextday = lastBusDay.replace(hour=15, minute=30, second=0, microsecond=0) + datetime.timedelta(days=50)
                else:
                    lastBusDay = datetime.datetime.now() - datetime.timedelta(hours=1)
                    lastBusDay = lastBusDay.replace(hour=9, minute=15, second=0, microsecond=0)
                    nextday = lastBusDay.replace(hour=15, minute=30, second=0, microsecond=0) + datetime.timedelta(days=150)

                # Fetch historical data from the API
                #print(symbol)
                #print(self.tok_symbols[symbol])
                #print(symbol)
                ret = self.api.get_time_price_series(
                    exchange=self.tok_symbols[symbol][:3],
                    token=self.tok_symbols[symbol][4:],
                    starttime=lastBusDay.timestamp(),
                    endtime=nextday.timestamp(),
                    interval=tf
                )
                # Process data into DataFrame
                
                df = pd.DataFrame(ret)

                if not df.empty:
                    #df = df.iloc[::-1].reset_index()
                    df['date'] = df['time']#pd.to_datetime(df['time'])
                    df['open'] = df['into'].astype(float)
                    df['high'] = df['inth'].astype(float)
                    df['close'] = df['intc'].astype(float)
                    df['low'] = df['intl'].astype(float)
                    df['volume'] = df['intv'].astype(int)
                    df1m = df[['date', 'open', 'high', 'low', 'close', 'volume', 'time']]
                    # Database handling
                    df1m['date']=pd.to_datetime(df1m['time'],format='%d-%m-%Y %H:%M:%S')
                    df1m['sqlite_timestamp'] = df1m['date'].apply(lambda x: x.strftime('%Y-%m-%d %H:%M:%S'))
                    df1m= df1m.iloc[::-1]
                    #print(df1m['time'].iloc[-1])
                    #if 'SILVERM' in symbol:
                    #    print(df1m)
                    self.lastupdates[symbol] = df1m['time'].iloc[-1]
                    df1m['symbol'] = symbol
                    

                    #print(df1m.tail(5))
                    if initial:
                        df1m=df1m.reset_index(drop=True)
                        self.dataframes[symbol]=df1m
                    else:
                        tdf=self.dataframes[symbol].copy()
                        self.dataframes[symbol] = pd.concat([df1m, tdf]).drop_duplicates(subset='time').sort_values(by='date', ascending=True).reset_index(drop=True)
                    #
                    #if 'SILVERM' in symbol:
                    #    print(self.dataframes[symbol])
                    return self.lastupdates

    def hist13(self, symbol, tf="1", initial=True):
        
            #try:
            #if symbol not in  list(self.dataframes.keys()):
            #    self.dataframes[symbol]=[]
            #if len(self.dataframes[symbol])<10:
            print(self.lastupdate)
            #if pd.to_datetime(datetime.datetime.now()) > (pd.to_datetime(self.lastupdate,format='%d-%m-%Y %H:%M:%S') + pd.to_timedelta(2, unit='minute')):
            if str(self.lastupdate) == '0' or initial:
                lastBusDay = datetime.datetime.today() - datetime.timedelta(days=45)
                lastBusDay = lastBusDay.replace(hour=9, minute=15, second=0, microsecond=0)
                nextday = lastBusDay.replace(hour=15, minute=30, second=0, microsecond=0) + datetime.timedelta(days=50)
            else:
                lastBusDay = datetime.datetime.now() - datetime.timedelta(hours=1)
                lastBusDay = lastBusDay.replace(hour=9, minute=15, second=0, microsecond=0)
                nextday = lastBusDay.replace(hour=15, minute=30, second=0, microsecond=0) + datetime.timedelta(days=150)

            # Fetch historical data from the API
            #print(symbol)
            #print(self.tok_symbols[symbol])
            print(symbol)
            if symbol=='SILVERMIC':
                print(self.tok_symbols[symbol])
            ret = self.api.get_time_price_series(
                exchange=self.tok_symbols[symbol][:3],
                token=self.tok_symbols[symbol][4:],
                starttime=lastBusDay.timestamp(),
                endtime=nextday.timestamp(),
                interval=tf
            )
            # Process data into DataFrame
            
            df = pd.DataFrame(ret)

            if symbol=='SILVERMIC':
                    print('omggggggggggg')
                    print(df)
                    print('ooooooooooooooooommmmmmgggggggggggg')
            if not df.empty:
                #df = df.iloc[::-1].reset_index()
                df['date'] = df['time']#pd.to_datetime(df['time'])
                df['open'] = df['into'].astype(float)
                df['high'] = df['inth'].astype(float)
                df['close'] = df['intc'].astype(float)
                df['low'] = df['intl'].astype(float)
                df['volume'] = df['intv'].astype(int)
                df1m = df[['date', 'open', 'high', 'low', 'close', 'volume', 'time']]
                if symbol=='SILVERMIC':
                    print('omggggggggggg')
                    print(df1m)
                    print('ooooooooooooooooommmmmmgggggggggggg')
                # Database handling
                df1m['date']=pd.to_datetime(df1m['time'],format='%d-%m-%Y %H:%M:%S')
                df1m['sqlite_timestamp'] = df1m['date'].apply(lambda x: x.strftime('%Y-%m-%d %H:%M:%S'))
                df1m= df1m.iloc[::-1]
                #print(df1m['time'].iloc[-1])
                #if 'SILVERM' in symbol:
                #    print(df1m)
                self.lastupdate = df1m['time'].iloc[-1]
                df1m['symbol'] = symbol
                

                #print(df1m.tail(5))
                if initial:
                    df1m=df1m.reset_index(drop=True)
                    self.dataframes[symbol]=df1m
                else:
                    tdf=self.dataframes[symbol].copy()
                    self.dataframes[symbol] = pd.concat([df1m, tdf]).drop_duplicates(subset='time').sort_values(by='date', ascending=True).reset_index(drop=True)
                #
                #if 'SILVERM' in symbol:
                #    print(self.dataframes[symbol])
                return self.lastupdate
            #except:
            #print('faield')
            #pass
    def equityhist(self, symbol, tf="1", initial=True):
        # Calculate time frame
        try:
            if self.topbottomlist:
                if str(self.lastupdate) == '0' or initial:
                    lastBusDay = datetime.datetime.today() - datetime.timedelta(days=45)
                    lastBusDay = lastBusDay.replace(hour=9, minute=15, second=0, microsecond=0)
                    nextday = lastBusDay.replace(hour=15, minute=30, second=0, microsecond=0) + datetime.timedelta(days=50)
                else:
                    lastBusDay = datetime.datetime.now() - datetime.timedelta(hours=1)
                    lastBusDay = lastBusDay.replace(hour=9, minute=15, second=0, microsecond=0)
                    nextday = lastBusDay.replace(hour=15, minute=30, second=0, microsecond=0) + datetime.timedelta(hours=5)

                # Fetch historical data from the API
                ret = self.api.get_time_price_series(
                    exchange=self.tok_symbols[symbol][:3],
                    token=self.tok_symbols[symbol][4:],
                    starttime=lastBusDay.timestamp(),
                    endtime=nextday.timestamp(),
                    interval=tf
                )
                # Process data into DataFrame
                df = pd.DataFrame(ret)
                if not df.empty:
                    #df = df.iloc[::-1].reset_index()
                    df['date'] = df['time']#pd.to_datetime(df['time'])
                    df['open'] = df['into'].astype(float)
                    df['high'] = df['inth'].astype(float)
                    df['close'] = df['intc'].astype(float)
                    df['low'] = df['intl'].astype(float)
                    df['volume'] = df['intv'].astype(int)
                    df1m = df[['date', 'open', 'high', 'low', 'close', 'volume', 'time']]
                    
                    
                    # Database handling
                    df1m['date']=pd.to_datetime(df1m['time'],format='%d-%m-%Y %H:%M:%S')
                    df1m['sqlite_timestamp'] = df1m['date'].apply(lambda x: x.strftime('%Y-%m-%d %H:%M:%S'))
                    df1m= df1m.iloc[::-1]
                    #print(df1m['time'].iloc[-1])
                    self.lastupdate = df1m['time'].iloc[-1]
                    df1m['symbol'] = symbol
                    

                    #print(df1m.tail(5))
                    if initial:
                        df1m=df1m.reset_index(drop=True)
                        self.dataframes[symbol]=df1m
                    else:
                        tdf=self.dataframes[symbol].copy()
                        self.dataframes[symbol] = pd.concat([df1m, tdf]).drop_duplicates(subset='time').sort_values(by='date', ascending=True).reset_index(drop=True)


                    return self.lastupdate
            else:
                time.sleep(1)
                return 0
            
        except:
            return 0
            pass


    def xATRTrailingStop_func(self,close, prev_close, prev_atr, nloss):
            if close > prev_atr and prev_close > prev_atr:
                return max(prev_atr, close - nloss)
            elif close < prev_atr and prev_close < prev_atr:
                return min(prev_atr, close + nloss)
            elif close > prev_atr:
                return close - nloss
            else:
                return close + nloss
    def utbot(self,df: pd.DataFrame,SENSITIVITY: int = 4,ATR_PERIOD: int = 10):

        df["TR"] = np.maximum(df["high"] - df["low"],np.maximum(np.abs(df["high"] - df["close"].shift(1)),np.abs(df["low"] - df["close"].shift(1))))
        df["ATR"] = df["TR"].rolling(window=ATR_PERIOD).mean()
        df["nLoss"] = SENSITIVITY * df["ATR"]
        df = df.reset_index(drop=True)
        # Function to compute ATRTrailingStop
       
        # Filling ATRTrailingStop Variable
        df["ATRTrailingStop"] = [0.0] + [np.nan for i in range(len(df) - 1)]
        for i in range(1, len(df)):
            df.loc[i, "ATRTrailingStop"] = self.xATRTrailingStop_func(
                df.loc[i, "close"],
                df.loc[i - 1, "close"],
                df.loc[i - 1, "ATRTrailingStop"],
                df.loc[i, "nLoss"],
            )
        # Calculate Buy and Sell signals
        df["Buy_Signal"] = (df["close"] > df["ATRTrailingStop"]) & (df["close"].shift(1) <= df["ATRTrailingStop"].shift(1))
        df["Sell_Signal"] = (df["close"] < df["ATRTrailingStop"]) & (df["close"].shift(1) >= df["ATRTrailingStop"].shift(1))
        # Print the resulting DataFrame with the calculated indicators and signals
        df2=(df[["date", "close", "ATR", "nLoss", "ATRTrailingStop"]])
        #df2['result']=np.where(df2['Buy_Signal'],0,np.where(df2['Sell_Signal'],1,2))
        df2['result']=np.where(df["close"] > df["ATRTrailingStop"] ,0,np.where(df["close"] < df["ATRTrailingStop"],1,2))
        return list(df2['result'])

    def ASSALGO(self,data: pd.DataFrame, amplitude: int = 2, channel_deviation: float = 2) -> pd.DataFrame:
        if data.empty:
            return [2,2,2,2,2,2]
        atr2 = TA.ATR(data, 100) / 2
        dev = channel_deviation * atr2
        high_price = data.high.rolling(amplitude).max().fillna(0)
        low_price = data.low.rolling(amplitude).min().fillna(0)
        highma = TA.EMA(data, period=amplitude, column="high")
        lowma = TA.EMA(data, period=amplitude, column="low")

        trend = np.zeros(len(data))
        next_trend = np.zeros(len(data))
        max_low_price = np.zeros(len(data))
        max_low_price[0] = data.low[0]
        min_high_price = np.zeros(len(data))
        min_high_price[0] = data.high[0]

        for i in range(1, len(data)):
            if next_trend[i - 1] == 1:
                max_low_price[i] = max(low_price[i - 1], max_low_price[i - 1])

                if highma[i] < max_low_price[i] and data.close[i] < data.low[i - 1]:
                    trend[i] = 1
                    next_trend[i] = 0
                    min_high_price[i] = high_price[i]
                else:
                    # assign previous values again
                    trend[i] = trend[i - 1]
                    next_trend[i] = next_trend[i - 1]
                    min_high_price[i] = min_high_price[i - 1]
            else:
                min_high_price[i] = min(high_price[i - 1], min_high_price[i - 1])

                if lowma[i] > min_high_price[i] and data.close[i] > data.high[i - 1]:
                    trend[i] = 0
                    next_trend[i] = 1
                    max_low_price[i] = low_price[i]
                else:
                    # assign previous values again
                    trend[i] = trend[i - 1]
                    next_trend[i] = next_trend[i - 1]
                    max_low_price[i] = max_low_price[i - 1]

        up = np.zeros(len(data))
        up[0] = max_low_price[0]
        down = np.zeros(len(data))
        down[0] = min_high_price[0]
        atr_high = np.zeros(len(data))
        atr_low = np.zeros(len(data))

        for i in range(1, len(data)):
            if trend[i] == 0:
                if trend[i - 1] != 0:
                    up[i] = down[i - 1]
                else:
                    up[i] = max(max_low_price[i - 1], up[i - 1])

                atr_high[i] = up[i] + dev[i]
                atr_low[i] = up[i] - dev[i]

            else:
                if trend[i - 1] != 1:
                    down[i] = up[i - 1]
                else:
                    down[i] = min(min_high_price[i - 1], down[i - 1])

                atr_high[i] = down[i] + dev[i]
                atr_low[i] = down[i] - dev[i]

        
        return trend
    
    def add_token_to_websocket(self, mtoken):
            destory=False
            #if symbol not in self.loadedwatchsymbols:

            token = ''
            stoken=''
            if mtoken in list(self.Mcx['Token']):
                row=self.Mcx[self.Mcx['Token'] == int(mtoken)].iloc[-1]
                token = row['FToken']
                stoken = row['SToken']
            elif mtoken in list(self.Nse['Token']):
                row = self.Nse[self.Nse['Token'] == int(mtoken)].iloc[-1]
                token = row['FToken']
                stoken = row['SToken']
            elif mtoken in list(self.Bse['Token']):
                row = self.Bse[self.Bse['Token'] == int(mtoken)].iloc[-1]
                token = row['FToken']
                stoken = row['SToken']
            elif mtoken in list(self.Nfo['Token']):
                row = self.Nfo[self.Nfo['Token'] == int(mtoken)].iloc[-1]
                token = row['FToken']
                stoken = row['SToken']
            elif mtoken in list(self.Bfo['Token']):
                row = self.Bfo[self.Bfo['Token'] == int(mtoken)].iloc[-1]
                token = row['FToken']
                stoken = row['SToken']
            elif mtoken in list(self.Cds['Token']):
                row = self.Cds[self.Cds['Token']== int(mtoken)].iloc[-1]
                token = row['FToken']
                stoken = row['SToken']
            else:
                destory=True
            symbol=row['TradingSymbol']
            self.prices[symbol]=float(self.api.get_quotes(token[:3],symbol)['lp'])
            if token != '':
                self.tok_symbols[symbol] = token
                self.loadedwatchsymbols.append(symbol)
                self.subscribe_list.append(token)
                self.symbols_tok[token] = symbol
                self.upstoxtok_symbols[symbol]=row['UToken']
                self.upstoxsymbols_tok[row['UToken']]=symbol
                if stoken in self.samlist:
                    self.subscribe_slist.append(stoken)
                    self.stok_symbols[symbol] = stoken
                    self.symbols_stok[stoken] = symbol
                    self.add_to_swebsocket(stoken)

                self.add_to_websocket(token)
            return destory
    def add_symbol_to_websocket(self, symbol):
        destory=False
        if symbol not in self.loadedwatchsymbols:

            token = ''
            stoken=''
            if symbol in list(self.Mcx['TradingSymbol']):
                row=self.Mcx[self.Mcx['TradingSymbol'] == str(symbol)].iloc[-1]
                token = row['FToken']
                stoken = row['SToken']
            elif symbol in list(self.Nse['TradingSymbol']):
                row = self.Nse[self.Nse['TradingSymbol'] == str(symbol)].iloc[-1]
                token = row['FToken']
                stoken = row['SToken']
            elif symbol in list(self.Bse['TradingSymbol']):
                row = self.Bse[self.Bse['TradingSymbol'] == str(symbol)].iloc[-1]
                token = row['FToken']
                stoken = row['SToken']
            elif symbol in list(self.Nfo['TradingSymbol']):
                row = self.Nfo[self.Nfo['TradingSymbol'] == str(symbol)].iloc[-1]
                token = row['FToken']
                stoken = row['SToken']
            elif symbol in list(self.Bfo['TradingSymbol']):
                row = self.Bfo[self.Bfo['TradingSymbol'] == str(symbol)].iloc[-1]
                token = row['FToken']
                stoken = row['SToken']
            elif symbol in list(self.Cds['TradingSymbol']):
                row = self.Cds[self.Cds['TradingSymbol']== str(symbol)].iloc[-1]
                token = row['FToken']
                stoken = row['SToken']
            else:
                destory=True
            self.prices[symbol]=float(self.api.get_quotes(token[:3],symbol)['lp'])
            if token != '':
                self.tok_symbols[symbol] = token
                self.loadedwatchsymbols.append(symbol)
                self.subscribe_list.append(token)
                self.symbols_tok[token] = symbol
                if stoken in self.samlist:
                    self.subscribe_slist.append(stoken)
                    self.stok_symbols[symbol] = stoken
                    self.symbols_stok[stoken] = symbol
                    self.add_to_swebsocket(stoken)

                self.add_to_websocket(token)
        return destory
    def symbol_to_token(self, symbol):
        destory=False
        token = 0
        stoken=''
        #if symbol not in self.loadedwatchsymbols:
            
        if symbol in list(self.Mcx['TradingSymbol']):
            row=self.Mcx[self.Mcx['TradingSymbol'] == str(symbol)].iloc[-1]
            token = row['Token']
            stoken = row['SToken']
        elif symbol in list(self.Nse['TradingSymbol']):
            row = self.Nse[self.Nse['TradingSymbol'] == str(symbol)].iloc[-1]
            token = row['Token']
            stoken = row['SToken']
        elif symbol in list(self.Bse['TradingSymbol']):
            row = self.Bse[self.Bse['TradingSymbol'] == str(symbol)].iloc[-1]
            token = row['FToken']
            stoken = row['SToken']
        elif symbol in list(self.Nfo['TradingSymbol']):
            row = self.Nfo[self.Nfo['TradingSymbol'] == str(symbol)].iloc[-1]
            token = row['Token']
            stoken = row['SToken']
        elif symbol in list(self.Bfo['TradingSymbol']):
            row = self.Bfo[self.Bfo['TradingSymbol'] == str(symbol)].iloc[-1]
            token = row['Token']
            stoken = row['SToken']
        elif symbol in list(self.Cds['TradingSymbol']):
            row = self.Cds[self.Cds['TradingSymbol']== str(symbol)].iloc[-1]
            token = row['Token']
            stoken = row['SToken']
        else:
            destory=True

            
        return int(token)

    def event_handler_order_update(self, message):
        print("order event: " + str(message))

    def event_handler_feed_update(self, inmessage):

        #print(f"feed update {inmessage}")
        self.SYMBOLDICT  # ,self.indexprice
        # e   Exchange
        # tk  Token
        # lp  LTP
        # pc  Percentage change
        # v   volume
        # o   Open price
        # h   High price
        # l   Low price
        # c   Close price
        # ap  Average trade price

        # print(indexprice)

        if 'lp' in inmessage:
            fields = ['ts', 'lp']

            message = {field: inmessage[field]
                       for field in set(fields) & set(inmessage.keys())}

            # feedtime = int(inmessage['ft'])
            # message['ft'] = str(datetime.datetime.fromtimestamp( feedtime ))

            # print("quote event: {0}".format(time.strftime('%d-%m-%Y %H:%M:%S')) + str(inmessage))

            # print(message)

            key = inmessage['e'] + '|' + inmessage['tk']

            if key in self.SYMBOLDICT:
                # print(key)
                # symbol_info =  self.SYMBOLDICT[key]
                # symbol_info.update(message)
                # print(symbol_info['lp'])
                self.SYMBOLDICT[key] = message['lp']
                # print(SYMBOLDICT[key]['lp'])
                self.prices[self.symbols_tok[key]] = float(message['lp'])
            else:
                self.SYMBOLDICT[key] = message['lp']
                self.prices[self.symbols_tok[key]] = float(message['lp'])
            # pd.DataFrame.from_dict(SYMBOLDICT).transpose()

    def open_callback(self):
        # global self.feed_opened
        self.feed_opened = True
        self.api.subscribe(self.subscribe_list)
    def close_callback(self):
        # global self.feed_opened
        self.feed_opened = False
        print(' iam sorry i am disconnect')
        #self.api.subscribe(self.subscribe_list)
    
    def atmfinder(self,k_values, a):
        # Find the nearest value in the list
        nearest_value = min(k_values, key=lambda x: abs(x - a))

        # Find the index of the nearest value
        nearest_index = k_values.index(nearest_value)

        # Calculate the average distance between the current and next element
        if nearest_index < len(k_values) - 1:
            next_value = k_values[nearest_index + 1]
            avg_distance = (next_value - nearest_value) / 2
        else:
            avg_distance = None  # No next element, cannot calculate average distance


        next_value = k_values[nearest_index + 1]

        return nearest_value, abs(next_value-nearest_value)


    def MainFutureSelect(self, Symbol,duration):
        # self._add_log(self.prices)
        # if Symbol=='BANKNIFTY':

        CurrentPrice = self.prices[Symbol]
        indexltp = float(CurrentPrice)
        #print(Symbol)
        #print(duration)
        Symbol=Symbol.replace('-EQ','')
        if Symbol in list(self.Nfo['Symbol']):
            k = self.Nfo[self.Nfo['Symbol'] == Symbol]
        elif Symbol in list(self.Nfo['Symbol']):
            k = self.Bfo[self.Bfo['Symbol'] == Symbol]
        elif Symbol in list(self.Mcx['Symbol']):
            k = self.Mcx[self.Mcx['Symbol'] == Symbol]
        elif Symbol in list(self.Cds['Symbol']):
            k = self.Cds[self.Cds['Symbol'] == Symbol]
        
        #self.Nfo[(self.Nfo['Symbol'] == 'MIDCPNIFTY') & (self.Nfo['Expiry_'].dt.date >= datetime.date.today()) & (self.Nfo['OptionType'] == 'XX')].iloc[2]['FToken']

        k=k[(k['Symbol'] == Symbol) & (k['Expiry_'].dt.date >= datetime.date.today()) & (k['OptionType'] == 'XX')]#.iloc[2]['FToken']
        k=k.sort_values(by='Expiry_')

        k['Expiry_'] = k['Expiry_'].dt.date
        #print(k)
        if 'Next Month' in duration:
            k=k.iloc[1]
            #self.add_symbol_to_websocket( k['TradingSymbol'])
            return k['TradingSymbol'], k['LotSize'],k['Expiry_'],int(k['Token'])
        k=k.iloc[0]
        #print(k)
        #self.add_symbol_to_websocket( k['TradingSymbol'])
        return k['TradingSymbol'], k['LotSize'],k['Expiry_'],k['Token']


    def MainEquityOptionSelect(self, Symbol, ordertype, strike, duration):
        try:
            CurrentPrice = self.prices[Symbol]
            indexltp = float(CurrentPrice)

            Symbol = Symbol.replace('-EQ', '')
            k = None  # Initialize k to None
            #print(Symbol)
            if Symbol in list(self.Nfo['Symbol']):
                k = self.Nfo[self.Nfo['Symbol'] == Symbol]
            elif Symbol in list(self.Bfo['Symbol']):
                k = self.Bfo[self.Bfo['Symbol'] == Symbol]
            elif Symbol in list(self.Mcx['Symbol']):
                k = self.Mcx[self.Mcx['Symbol'] == Symbol]
            elif Symbol in list(self.Cds['Symbol']):
                k = self.Cds[self.Cds['Symbol'] == Symbol]
            #print(k)
            if k is not None:  # Check if k is assigned a value
                k['Expiry_'] = k['Expiry_'].dt.date
                stre = list(k['Expiry_'].unique())
                stre.sort(reverse=False)
                currentweek, nextweek, currentmonth, nextmonth = self.get_week_and_month_dates(datetime.date.today(), stre)
                exx = None
                if 'Current Week' in duration:
                    exx = currentweek
                elif 'Next Week' in duration:
                    exx = nextweek
                elif 'Current Month' in duration:
                    exx = currentmonth
                elif 'Next Month' in duration:
                    exx = nextmonth
                else:
                    exx = currentweek

                gt = list(k['StrikePrice'].unique())
                gt.sort(reverse=False)
                k = k[k['Expiry_'] == exx]

                atmstrike, distance = self.atmfinder(gt, indexltp)
                index_of_find = gt.index(atmstrike)
                value_two_ahead = gt[index_of_find - (strike)]

                batmstrike = abs(gt[index_of_find - (strike)])
                bk = k[k['StrikePrice'] == batmstrike]
                satmstrike = abs(gt[index_of_find + (strike)])
                sk = k[k['StrikePrice'] == satmstrike]

                if ordertype == 'CE':
                    k = bk[bk['OptionType'] == 'CE']
                    self.add_symbol_to_websocket(k.iloc[-1]['TradingSymbol'])
                    return k.iloc[-1]['TradingSymbol'], k.iloc[-1]['LotSize'], k.iloc[-1]['Expiry_'], int(k.iloc[-1]['Token'])
                else:
                    k = sk[sk['OptionType'] == 'PE']
                    self.add_symbol_to_websocket(k.iloc[-1]['TradingSymbol'])
                    return k.iloc[-1]['TradingSymbol'], k.iloc[-1]['LotSize'], k.iloc[-1]['Expiry_'], int(k.iloc[-1]['Token'])
            else:
                print("Symbol not found in any list.")
                return None, None, None, None  # Return default values or handle the case appropriately
        except Exception as e:
            print(f"Error in MainEquityOptionSelect: {e}")
    def MainDirectOptionSelect(self, Symbol):

        if Symbol in list(self.Nfo['TradingSymbol']):
            k = self.Nfo[self.Nfo['TradingSymbol'] == Symbol]
        elif Symbol in list(self.Nfo['TradingSymbol']):
            k = self.Bfo[self.Bfo['TradingSymbol'] == Symbol]
        elif Symbol in list(self.Mcx['TradingSymbol']):
            k = self.Mcx[self.Mcx['TradingSymbol'] == Symbol]
        elif Symbol in list(self.Cds['TradingSymbol']):
            k = self.Cds[self.Cds['TradingSymbol'] == Symbol]
        
        k['Expiry_'] = k['Expiry_'].dt.date
        
        ftok=str(k.iloc[-1]['Exchange'])+'|'+str(int(k.iloc[-1]['Token']))
        self.add_to_websocket(ftok)
        self.add_symbol_to_websocket( k.iloc[-1]['TradingSymbol'])
        return k.iloc[-1]['TradingSymbol'], k.iloc[-1]['LotSize'],k.iloc[-1]['Expiry_'],int(k.iloc[-1]['Token'])

    def MainOptionSelect(self, Symbol, ordertype, strike,duration):
        # self._add_log(self.prices)
        # if Symbol=='BANKNIFTY':

        CurrentPrice = self.prices[Symbol]
        indexltp = float(CurrentPrice)
        #print(Symbol)
        print(duration)
        if Symbol in list(self.Nfo['Symbol']):
            k = self.Nfo[self.Nfo['Symbol'] == Symbol]
        elif Symbol in list(self.Nfo['Symbol']):
            k = self.Bfo[self.Bfo['Symbol'] == Symbol]
        elif Symbol in list(self.Mcx['Symbol']):
            k = self.Mcx[self.Mcx['Symbol'] == Symbol]
        elif Symbol in list(self.Cds['Symbol']):
            k = self.Cds[self.Cds['Symbol'] == Symbol]
        
        k['Expiry_'] = k['Expiry_'].dt.date
        stre = list(k['Expiry_'].unique())
        stre.sort(reverse=False)
        currentweek, nextweek, currentmonth, nextmonth = self.get_week_and_month_dates(datetime.date.today(), stre)
        exx=None

        if Symbol not in self.Mcxlist:
            if 'Current Week' in duration:
                exx=currentweek
            elif 'Next Week' in duration:
                exx=nextweek
            elif 'Current Month' in duration:
                exx=currentmonth
            elif 'Next Month' in duration:
                exx=nextmonth
            else:
                exx=currentweek
        else:
            if 'Current' in duration:
                exx=currentmonth
            else:
                exx=nextmonth

        #print(exx)
        k=k[k['Expiry_']==exx]
        gt=list(k['StrikePrice'].unique())
        if Symbol=='NIFTY':
            gt = [value for value in gt if value % 100 != 50]  # Remove values ending with '50'  
        gt.sort(reverse=False)
        print(gt)
        atmstrike,distance=self.atmfinder(gt, indexltp)
        print('################################# prince of persiws=')
        print(atmstrike)
        print(distance)

        batmstrike = abs(atmstrike-(strike*distance))
        bk = k[k['StrikePrice'] == batmstrike]
        satmstrike = abs(atmstrike+(strike*distance))
        sk = k[k['StrikePrice'] == satmstrike]

        if ordertype == 'CE':
            k = bk[bk['OptionType'] == 'CE']
            ftok=str(k.iloc[-1]['Exchange'])+'|'+str(int(k.iloc[-1]['Token']))
            self.add_to_websocket(ftok)
            self.add_symbol_to_websocket( k.iloc[-1]['TradingSymbol'])
            
            return k.iloc[-1]['TradingSymbol'], k.iloc[-1]['LotSize'],k.iloc[-1]['Expiry_'],int(k.iloc[-1]['Token'])
        else:
            k = sk[sk['OptionType'] == 'PE']
            ftok=str(k.iloc[-1]['Exchange'])+'|'+str(int(k.iloc[-1]['Token']))
            self.add_to_websocket(ftok)
            self.add_symbol_to_websocket( k.iloc[-1]['TradingSymbol'])
            return k.iloc[-1]['TradingSymbol'], k.iloc[-1]['LotSize'],k.iloc[-1]['Expiry_'],int(k.iloc[-1]['Token'])

    def MainEquitySelect(self, Symbol):
        if Symbol in list(self.Nse['Symbol']):
            k = self.Nse[self.Nse['Symbol'] == Symbol]
            k = k[k['Instrument'] == 'EQ']

            if not k.empty:
                self.add_symbol_to_websocket(k.iloc[-1]['TradingSymbol'])
                return k.iloc[-1]['TradingSymbol'], k.iloc[-1]['LotSize'], int(k.iloc[-1]['Token'])
            else:
                # Handle the case when the DataFrame is empty
                print(f"No data found for symbol: {Symbol}")
                return None, None, None
        else:
            # Handle the case when the symbol is not found in the DataFrame
            print(f"Symbol not found: {Symbol}")
            return None, None, None
    def contracts(self):
        check = True  # running_status()
        import requests
        import zipfile
        import os
        import pandas as pd

        if check:
            root = 'https://api.shoonya.com/'
            masters = ['NSE_symbols.txt.zip','BSE_symbols.txt.zip', 'NFO_symbols.txt.zip','BFO_symbols.txt.zip',
                       'CDS_symbols.txt.zip', 'MCX_symbols.txt.zip']

            for zip_file in masters:
                print(f'downloading {zip_file}')
                url = root + zip_file
                r = requests.get(url, allow_redirects=True)
                open(zip_file, 'wb').write(r.content)
                file_to_extract = zip_file.split()

                try:
                    with zipfile.ZipFile(zip_file) as z:
                        z.extractall()
                        print("Extracted: ", zip_file)
                except:
                    print("Invalid file")

                os.remove(zip_file)

        Nse = pd.read_csv('NSE_symbols.txt')
        Nse = Nse.iloc[:, :-1]
        Bse = pd.read_csv('BSE_symbols.txt')
        Bse = Bse.iloc[:, :-1]
        Bfo = pd.read_csv('BFO_symbols.txt')
        Bfo = Bfo.iloc[:, :-1]
        Nfo = pd.read_csv('NFO_symbols.txt')
        Nfo = Nfo.iloc[:, :-1]
        Mcx = pd.read_csv('MCX_symbols.txt')
        Mcx = Mcx.iloc[:, :-1]
        Cds = pd.read_csv('CDS_symbols.txt')
        Cds = Cds.iloc[:, :-1]
        n = Nfo
        lists = n.values.tolist()
        for i in range(0, len(lists)):
            hold = lists[i][0]+' '+lists[i][3]+' ' + \
                lists[i][5].replace('-', '')+' ' + \
                str(lists[i][8])+' '+lists[i][7]
            lists[i].append(hold)
        Nfo = pd.DataFrame(lists, columns=['Exchange', 'Token', 'LotSize', 'Symbol', 'TradingSymbol', 'Expiry',
                                           'Instrument', 'OptionType', 'StrikePrice', 'TickSize', 'Ticker'])
        #Nfo = Nfo[(Nfo['Symbol'] == 'BANKNIFTY') | (Nfo['Symbol'] == 'NIFTY') | (Nfo['Symbol'] == 'FINNIFTY') | (Nfo['Symbol'] == 'MIDCPNIFTY')]
        Nfo['FToken'] = Nfo['Exchange']+'|'+Nfo['Token'].apply(str)
        Nfo['SToken']=Nfo['Token'].apply(str)+'_NFO'
        Nfo['UToken']='NSE_FO|'+Nfo['Token'].apply(str)
        

        n = Bfo
        lists = n.values.tolist()
        for i in range(0, len(lists)):
            hold = lists[i][0]+' '+lists[i][3]+' ' + \
                lists[i][5].replace('-', '')+' ' + \
                str(lists[i][8])+' '+lists[i][7]
            lists[i].append(hold)
        Bfo = pd.DataFrame(lists, columns=['Exchange', 'Token', 'LotSize', 'Symbol', 'TradingSymbol', 'Expiry',
                                           'Instrument', 'OptionType', 'StrikePrice', 'TickSize', 'Ticker'])
        #Bfo = Bfo[(Bfo['Symbol'] == 'SENSEX') | (Bfo['Symbol'] == 'NIFTY') | (Bfo['Symbol'] == 'FINNIFTY')]
        Bfo['FToken'] = Bfo['Exchange']+'|'+Bfo['Token'].apply(str)
        Bfo['SToken']=Bfo['Token'].apply(str)+'_BFO'
        Bfo['UToken']='BSE_FO|'+Bfo['Token'].apply(str)
        

        n = Nse
        lists = n.values.tolist()
        for i in range(0, len(lists)):
            hold = str(lists[i][0])+' '+str(lists[i][3])+' '+str(lists[i][5])
            lists[i].append(hold)
        Nse = pd.DataFrame(lists, columns=['Exchange', 'Token', 'LotSize', 'Symbol', 'TradingSymbol', 'Instrument',
                                           'TickSize', 'Ticker'])
        Nse['FToken'] = Nse['Exchange']+'|'+Nse['Token'].apply(str)
        Nse['SToken']=Nse['Token'].apply(str)+'_NSE'
        Nse['UToken'] = 'NSE_EQ'+'|'+Nse['Token'].apply(str)

        n = Bse
        lists = n.values.tolist()
        for i in range(0, len(lists)):
            hold = str(lists[i][0])+' '+str(lists[i][3])+' '+str(lists[i][5])
            lists[i].append(hold)
        Bse = pd.DataFrame(lists, columns=['Exchange', 'Token', 'LotSize', 'Symbol', 'TradingSymbol', 'Instrument',
                                           'TickSize', 'Ticker'])
        Bse['FToken'] = Bse['Exchange']+'|'+Bse['Token'].apply(str)
        Bse['SToken']=Bse['Token'].apply(str)+'_BSE'
        Bse['UToken'] = 'BSE_EQ'+'|'+Bse['Token'].apply(str)

        n = Mcx
        lists = n.values.tolist()
        for i in range(0, len(lists)):
            hold = str(lists[i][0])+' '+str(lists[i][4])+' '+str(lists[i]
                                                                 [6].replace('-', ''))+' '+str(lists[i][9])+' '+str(lists[i][8])
            lists[i].append(hold)
        Mcx = pd.DataFrame(lists, columns=['Exchange', 'Token', 'LotSize', 'GNGD', 'Symbol', 'TradingSymbol',
                                           'Expiry', 'Instrument', 'OptionType', 'StrikePrice', 'TickSize', 'Ticker'])
        #Mcx = Mcx[Mcx['Symbol'] == 'CRUDEOIL']
        Mcx['FToken'] = Mcx['Exchange']+'|'+Mcx['Token'].apply(str)
        Mcx['SToken']=Mcx['Token'].apply(str)+'_MFO'
        
        Mcx['UToken'] = 'MCX_FO'+'|'+Mcx['Token'].apply(str)
        
        n = Cds
        lists = n.values.tolist()

        Cds = pd.DataFrame(lists, columns=['Exchange', 'Token', 'LotSize', 'Precision', 'Multiplier', 'Symbol',
                                           'TradingSymbol', 'Expiry', 'Instrument', 'OptionType', 'StrikePrice',
                                           'TickSize'])
        Cds = Cds[Cds['Symbol'] == 'USDINR']
        Cds['FToken'] = Cds['Exchange']+'|'+Cds['Token'].apply(str)
        Cds['SToken']=Cds['Token'].apply(str)+'_CDS'



        Cds['Expiry_'] = pd.to_datetime(Cds['Expiry'])
        Mcx['Expiry_'] = pd.to_datetime(Mcx['Expiry'])
        Nfo['Expiry_'] = pd.to_datetime(Nfo['Expiry'])
        Bfo['Expiry_'] = pd.to_datetime(Bfo['Expiry'])
        Cds = Cds.sort_values(by='Expiry_')
        Mcx = Mcx.sort_values(by='Expiry_')
        Nfo = Nfo.sort_values(by='Expiry_')
        Bfo = Bfo.sort_values(by='Expiry_')
        return Nse, Cds, Mcx, Nfo,Bse,Bfo
    def login(self):
        headers = {
            'Content-Type': 'application/json',
            'Accept': 'application/json'}
        requestBody = {"userId": "DR45745","password": "King@4963","yob": "1999"}
        try:
            r = requests.post('https://api.stocknote.com/login', data=json.dumps(requestBody), headers=headers)
            r.raise_for_status()
            print(r.json())
            self.session_token = r.json()['sessionToken']
        except requests.exceptions.RequestException as req_err:
            print(f"Error during login request: {req_err}")
    def on_message(self, ws, msg):
        k = eval(msg)
        self.sprices[self.symbols_stok[k['response']['data']['sym']]] = float(k['response']['data']['ltp'])
        self.prices[self.symbols_stok[k['response']['data']['sym']]] = float(k['response']['data']['ltp'])
        if self.updatelist:
            df_symbols = pd.DataFrame({"symbol": self.subscribe_slist})
            json_data = df_symbols.to_json(orient="records")
            data = ('{"request":{"streaming_type":"quote", "data":{"symbols":'+ json_data+'},"request_type":"subscribe", "response_format":"json"}}' )
            ws.send(data)
            ws.send("\n")
            ws.send(data)
            ws.send("\n")
            self.updatelist=False

    def on_error(self, ws, error):
        print(error)
        for i in range(0,len(self.subscribe_slist)):
            if str(error) ==self.subscribe_slist[i]:
                del self.subscribe_slist[i]

    def on_close(self, ws):
        print("Connection Closed")

    def on_open(self, ws):
        
        df_symbols = pd.DataFrame({"symbol": self.subscribe_slist})
        # Convert the DataFrame to a JSON string
        json_data = df_symbols.to_json(orient="records")
        # print(json_data)
        print(len(json_data))
        print("Sending json")
        data = (
            '{"request":{"streaming_type":"quote", "data":{"symbols":'
            + json_data
            + '},"request_type":"subscribe", "response_format":"json"}}'
        )
        ws.send(data)
        ws.send("\n")

    def run_websocket(self):
        #global retry_count
        while True:
            #print('kkkkkkkk')
            try:
                import websocket
                self.login()
                headers = {'x-session-token': self.session_token}

                self.ws = websocket.WebSocketApp("wss://stream.stocknote.com", on_open=self.on_open, on_message=self.on_message,
                                                on_error=self.on_error, on_close=self.on_close, header=headers)
                self.ws.run_forever(ping_interval=3, reconnect=5)

            except Exception as e:
                print(f"An error occurred in s websocket: {e}")
                time.sleep(5)
                import websocket
                self.login()
                headers = {'x-session-token': self.session_token}

                self.ws = websocket.WebSocketApp("wss://stream.stocknote.com", on_open=self.on_open, on_message=self.on_message,
                                                on_error=self.on_error, on_close=self.on_close, header=headers)
                self.ws.run_forever(ping_interval=3, reconnect=5)
                pass

    def get_week_and_month_dates(self, currentdate, date_list):
        date_list.sort(reverse=False)
        currentweek = None
        nextweek = None
        currentmonth = None
        nextmonth = None

        # Get dates for the current week
        currentweek = date_list[0]
        nextweek = date_list[1]

        duplicatecurrentmonth = [i for i in date_list if i.month == currentweek.month and i.year == currentweek.year]

        if duplicatecurrentmonth:
            currentmonth = duplicatecurrentmonth[-1]
            next_month_date = currentmonth + relativedelta(months=1)
            next_month_dates = [i for i in date_list if next_month_date.year == i.year and next_month_date.month == i.month]

            if next_month_dates:
                nextmonth = next_month_dates[-1]

        print(currentweek, nextweek, currentmonth, nextmonth)
        return currentweek, nextweek, currentmonth, nextmonth
