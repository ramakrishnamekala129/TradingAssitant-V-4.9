from traceback import format_exc
import ssl
import hashlib
from bson import json_util
from bson import ObjectId
import razorpay
import datetime
from flask_socketio import SocketIO, emit
from waitress import serve
from flask import Flask, request, jsonify, render_template, redirect, url_for, make_response, session,flash
from flask_jwt_extended import JWTManager, create_access_token, jwt_required, get_jwt_identity
#from pymongo import MongoClient
import secret_key
import pymongo
import certifi
import requests
from connectors.connector import Exchange
import logging
import yaml
import pyotp
from levelbased import *
from threading import Thread,Lock
from models import *
import json
from flask_mail import Mail, Message
import bcrypt
import secrets
import hashlib
import ast
from tabulate import tabulate
"""
Planning to add more here eventually, for now will be used for handling keys.
"""

# Set this to something unique.
pin = '1234'


# Generate unique token from pin.  This adds a marginal amount of security.
def get_token():
    token = hashlib.sha224(pin.encode('utf-8'))
    return token.hexdigest()




def parse_webhook(webhook_data):

    """
    This function takes the string from tradingview and turns it into a python dict.
    :param webhook_data: POST data from tradingview, as a string.
    :return: Dictionary version of string.
    """

    data = ast.literal_eval(webhook_data)
    return data
with open('main_cred.yml') as f:
    cred = yaml.load(f, Loader=yaml.FullLoader)

#gddfgdf
# from NorenRestApiPy.NorenApi import  NorenApi
from NorenApi import NorenApi
def quickedit(enabled=0): # This is a patch to the system that sometimes hangs
        import ctypes

        # -10 is input handle => STD_INPUT_HANDLE (DWORD) -10 | https://docs.microsoft.com/en-us/windows/console/getstdhandle
        # default = (0x4|0x80|0x20|0x2|0x10|0x1|0x40|0x200)
        # 0x40 is quick edit, #0x20 is insert mode
        # 0x8 is disabled by default
        # https://docs.microsoft.com/en-us/windows/console/setconsolemode
        kernel32 = ctypes.windll.kernel32
        if enabled:
            kernel32.SetConsoleMode(kernel32.GetStdHandle(-10), (0x4|0x80|0x20|0x2|0x10|0x1|0x40|0x100))
            print("Console Quick Edit Enabled")
        else:
            kernel32.SetConsoleMode(kernel32.GetStdHandle(-10), (0x4|0x80|0x00|0x2|0x10|0x1|0x00|0x100))
            print("Console Quick Edit Disabled")

#quickedit(0) # Disable quick edit in terminaldef quickedit(enabled=1): # This is a patch to the system that sometimes hangs

''''''
#quickedit(0) # Disable quick edit in terminal


class Order:
    def __init__(self, buy_or_sell: str = None, product_type: str = None,
                 exchange: str = None, tradingsymbol: str = None,
                 price_type: str = None, quantity: int = None,
                 price: float = None, trigger_price: float = None, discloseqty: int = 0,
                 retention: str = 'DAY', remarks: str = "tag",
                 order_id: str = None):
        self.buy_or_sell = buy_or_sell
        self.product_type = product_type
        self.exchange = exchange
        self.tradingsymbol = tradingsymbol
        self.quantity = quantity
        self.discloseqty = discloseqty
        self.price_type = price_type
        self.price = price
        self.trigger_price = trigger_price
        self.retention = retention
        self.remarks = remarks
        self.order_id = None


class ShoonyaApiPy(NorenApi):

    def __init__(self):
        NorenApi.__init__(self, host='https://api.shoonya.com/NorenWClientTP/',
                          websocket='wss://api.shoonya.com/NorenWSTP/')
        global api
        api = self

    def place_basket(self, orders):

        resp_err = 0
        resp_ok = 0
        result = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=10) as executor:

            future_to_url = {executor.submit(
                self.place_order, order): order for order in orders}
            for future in concurrent.futures.as_completed(future_to_url):
                url = future_to_url[future]
            try:
                result.append(future.result())
            except Exception as exc:
                print(exc)
                resp_err = resp_err + 1
            else:
                resp_ok = resp_ok + 1

        return result

    def placeOrder(self, order: Order):
        ret = NorenApi.place_order(self, buy_or_sell=order.buy_or_sell, product_type=order.product_type,
                                   exchange=order.exchange, tradingsymbol=order.tradingsymbol,
                                   quantity=order.quantity, discloseqty=order.discloseqty, price_type=order.price_type,
                                   price=order.price, trigger_price=order.trigger_price,
                                   retention=order.retention, remarks=order.remarks)
        # print(ret)

        return ret

api1 = ShoonyaApiPy()
api = ShoonyaApiPy()
# ret = api.login(userid=user, password=pwd, twoFA=token, vendor_code=vc, api_secret=app_key, imei=imei)
client = pymongo.MongoClient('mongodb://localhost:27017', maxPoolSize=5)
db = client["demo"]

z=db['shoonyaloginsess'].find_one({'usr':cred['user'],'date':str(datetime.datetime.now().date())})
if z:
    usersession=db['shoonyaloginsess'].find_one({'usr':cred['user'],'date':str(datetime.datetime.now().date())})['session']
    ret = api.set_session(userid= cred['user'], password = cred['pwd'], usertoken= usersession)
    print('already login')
    sessionusertoken=usersession

    j=(api.get_quotes('NSE','Nifty 50'))
    if j is None:
        ret = api.login(userid=cred['user'], password=cred['pwd'], twoFA=pyotp.TOTP(cred['factor2']).now(), vendor_code=cred['vc'], api_secret=cred['apikey'], imei=cred['imei'])
        db['shoonyaloginsess'].update_one(
            {'usr': cred['user']},  # Filter to match the user document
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
        sessionusertoken=ret['susertoken']

else:
    ret = api.login(userid=cred['user'], password=cred['pwd'], twoFA=pyotp.TOTP(cred['factor2']).now(), vendor_code=cred['vc'], api_secret=cred['apikey'], imei=cred['imei'])
    db['shoonyaloginsess'].update_one(
        {'usr': cred['user']},  # Filter to match the user document
        {
            '$set': {
                'date': str(datetime.datetime.now().date()),  # Update the date
                'session': ret['susertoken']         # Update the session token
            }
        },
        upsert=True  # Insert the document if it doesn't exist
    )
    print('relogin')
    sessionusertoken=ret['susertoken']






# Create and configure the logger object

logger = logging.getLogger()

logger.setLevel(logging.DEBUG)


ca = certifi.where()
app = Flask(__name__, static_url_path='/static')
jwt = JWTManager(app)
#logging.basicConfig(filename='werkzeug_errors.log', level=logging.DEBUG)
async_mode = None
#async_mode='gevent'
async_mode='eventlet'
socketio = SocketIO(app, async_mode=async_mode)
thread = None
thread_lock = Lock()
# Get the logger for werkzeug

app.config['JWT_SECRET_KEY'] = 'Tradingassitant'
app.config['JWT_ACCESS_TOKEN_EXPIRES'] = datetime.timedelta(days=1)
app.secret_key = 'your_secret_key'

# Flask-Mail configuration (replace with your email settings)
app.config['MAIL_SERVER'] = 'smtp.gmail.com'
app.config['MAIL_PORT'] = 465
app.config['MAIL_USE_SSL'] = True
app.config['MAIL_USERNAME'] = 'ramakrishnamekala128@gmail.com'
app.config['MAIL_PASSWORD'] = 'lsda twhn cmqw zmbn'
mail = Mail(app)
threads = {}
# your connection string
# client = MongoClient(    "mongodb+srv://ramakrishnamekala129:Ramu1303@cluster0.cjdnkgy.mongodb.net/")
#logging.basicConfig(level=logging.DEBUG, format='%(asctime)s - %(levelname)s - %(message)s')
#if not app.debug:  # Only configure a custom logger for non-debug mode
import logging
from logging.handlers import RotatingFileHandler

file_handler = RotatingFileHandler('trade_app.log', maxBytes=10240, backupCount=10)
file_handler.setLevel(logging.INFO)
file_handler.setFormatter(logging.Formatter(
    '%(asctime)s %(levelname)s: %(message)s [in %(pathname)s:%(lineno)d]'
))
app.logger.addHandler(file_handler)
freeday=1
orders_collection = db["orders"]
positions_collection = db["positions"]
users_collection = db["users"]
apikeys_collection = db["apis"]
strategy_collection=db['strategies']
eqstrategy_collection=db['eqstrategies']
history_collection = db["historical"]
opositions_collection=db['Opositions']
payreceipt_collection=db['payreceipt']
broker_collection=db['broker']
subscriptionperiod_collection=db['subscriptionperiod']
admincontrol_collection=db['admincontrol']
stockstoday_collection=db['stocktoday']
ohedgepositions_collection=db['ohedgepositions']
adminco=list(admincontrol_collection.find())
strategyinput_collection=db['strategyinput']
strategyco=list(strategyinput_collection.find())

if not adminco:
    aa=[
    {'symbol':"BANKNIFTY",'controlmode':False,'Buytrade':True,'Selltrade':False},
    {'symbol':"NIFTY",'controlmode':False,'Buytrade':True,'Selltrade':False},
    {'symbol':"FINNIFTY",'controlmode':False,'Buytrade':True,'Selltrade':False},
    {'symbol':"MIDCPNIFTY",'controlmode':False,'Buytrade':True,'Selltrade':False}]
    admincontrol_collection.insert_many(aa)
if not strategyco:
    aa=[
    {'strategy':"EMA",'r1':19,'k1':20,'r2':19,'k2':20,"timeframe":"5m",'update':False},
    {'strategy':"SSALGO",'r1':2,'k1':2,'r2':2,'k2':2,"timeframe":"5m",'update':False},
    {'strategy':"SSAUTO",'r1':5,'k1':10,'r2':5,'k2':10,"timeframe":"5m",'update':False},
    {'strategy':"PEMA",'r1':10,'k1':20,'r2':10,'k2':20,"timeframe":"5m",'update':False},
    {'strategy':"SSEQUITYFNO",'r1':2,'k1':2,'r2':7,'k2':0,"timeframe":"5m",'update':False}]
    strategyinput_collection.insert_many(aa)
strategyco=list(strategyinput_collection.find({'strategy':"SSEQUITYFNO"}))
if not strategyco:
    aa=[{'strategy':"SSEQUITYFNO",'r1':2,'k1':2,'r2':7,'k2':0,"timeframe":"5m",'update':False}]
    strategyinput_collection.insert_many(aa)
# Create a compound index on date and symbol
strategyco=list(strategyinput_collection.find({'strategy':"SSTRIKE"}))
if not strategyco:
    aa=[{'strategy':"SSTRIKE",'r1':143,'k1':143,'r2':0,'k2':0,"timeframe":"5m",'update':False},]
    strategyinput_collection.insert_many(aa)
strategyco=list(strategyinput_collection.find({'strategy':"RF"}))
if not strategyco:
    aa=[{'strategy':"RF",'r1':20,'k1':3.5,'r2':0,'k2':0,"timeframe":"5m",'update':False},]
    strategyinput_collection.insert_many(aa)
history_collection.create_index([("time", pymongo.ASCENDING), ("symbol", pymongo.ASCENDING)], unique=True)

#apico=list(apikeys_collection.find({'broker':"aliceblue"}))
result = apikeys_collection.update_many(
    {'$or': [{'broker': None}, {'broker': ""}]},
    {'$set': {'broker': "aliceblue"}}
)



trader = Exchange(api, db,cred,api1,sessionusertoken)
trader.real=True
def redine():
    orders = list(positions_collection.find())
    for j in orders:
        trader.ordersids.append(j['entry_id'])
        trader.add_symbol_to_websocket((j['optionname']))
        trader.trades.append(LevelBasedTrade(j))

def redine1():
    #try:
    orders = list(orders_collection.find())
    for j in orders:
        #if j['time'] not in trader.ordersids:
        try:
            trader.fakeorders[j['time']]=j
            trader.breakoutstrats[j['time']] = HuntLevel(trader, j['trigger_price'], j['trigger_type'], j['symbol'], j['comparator_type'],
                                                 j['option_type'], j['strike'], j['lot'], j['trail'], j['trail_stoploss'], j['tp_1'], j['tp_2'], j['sl'], j['strike'], j['time'])
        except:
            pass

    orders = list(positions_collection.find())
    for j in orders:
        #if j['time'] not in trader.ordersids:
        try:
            if j['status']=='open':
                trader.add_symbol_to_websocket(j['optionname'])
                trader.positions[j['entry_id']]=j
            else:
                #if j['status']=='open':
                #trader.add_symbol_to_websocket(j['optionname'])
                trader.closedpositions[j['entry_id']]=j
        except:
            pass
    orders = list(strategy_collection.find({'status': {'$in': ['opened', 'paused']}}))
    for j in orders:
        try:
            trader.ostrategies.append(j)
        except:
            pass



#redine()
tanl = 1
@app.template_filter('dateformat')
def dateformat(value):
    return datetime.datetime.fromtimestamp(value).strftime('%H:%M:%S')

@app.route('/wss')
def wsindex():
    if 'username' not in session:
        return redirect(url_for('login'))
    return render_template('wssindex.html', async_mode=socketio.async_mode)

@socketio.on('connect')
def handle_connect():
    user = session.get('username', 'default_user')
    sid = request.sid
    if sid not in threads:
        threads[sid] = socketio.start_background_task(background_thread, user, sid)
    emit('my_response', {'data': f'Connected as {user}', 'count': 0}, room=sid)

def background_thread(username, sid):
    """Example of how to send server generated events to clients."""
    count = 0
    while True:
        socketio.sleep(0.5)
        count += 1
        pos = []

        try:
            pos = trader.allpos[username]  # Assuming this is a dictionary or list
        except Exception as e:
            #print(f"Error fetching positions for {username}: {e}")
            pos = []

        # Ensure the data is JSON-serializable
        pos_json = []
        try:
            pos_json = json.dumps(pos)
        except Exception as e:
            print(f"Error serializing positions for {username}: {e}")
            pos_json = json.dumps([])
        #pos=[]
        socketio.emit('my_response',
                      {'data': f'{username}', 'count': count, 'position': pos},
                      room=sid)

@socketio.event
def my_event(message):
    session['receive_count'] = session.get('receive_count', 0) + 1
    emit('my_response', {'data': message['data'], 'count': session['receive_count']})

@socketio.on('test_message')
def handle_message(data):
    print('received message: ' + str(data))
    emit('test_response', {'data': 'Test response sent'})

@socketio.on('broadcast_message')
def handle_broadcast(data):
    print('received: ' + str(data))
    emit('broadcast_response', {'data': 'Broadcast sent'}, broadcast=True)

@app.route('/webhook', methods=['POST'])
def webhook():
    if request.method == 'POST':
        # Parse the string data from tradingview into a python dict
        data = parse_webhook(request.get_data(as_text=True))
        # Check that the key is correct
        print(data)
        if   str(get_token()) in data['alert_name']:
            print(' [Alert Received] ')
            print(data['stocks'])
            if 'BUY' in (data['alert_name']).upper():
                print('I AM BUYING ALLL')
            print('POST Received:', data['stocks'])
            stocks=[stock.strip() for stock in data['stocks'].split(',')]

            #chatid=4128957645
            chatid=4128957645
            chatid=1001904195117
            #chatid=6423665415
            botcode="5386609048:AAF_BZIT-lTm_moW46Srs44aP2_I_xNKunw"
            botcode="7055737743:AAGHfZGkwD07HiaCKVwztrZxYNBNXwZu0pI"

            if not  trader.currentstocklist:
                stocks=[stock.strip() for stock in data['stocks'].split(',')][-25:]
                prices=[float(stock.strip()) for stock in data['trigger_prices'].split(',')][-25:]
                for i in range(0,len(stocks)):
                    if not stockstoday_collection.find_one({'date': str(datetime.datetime.now().date()), 'stocks': stocks[i]}):
                        stockstoday_collection.insert_one({'date':str(datetime.datetime.now().date()),'stocks':stocks[i],'time':str(datetime.datetime.now().time()),'prices':prices[i]})


                g=(str(tabulate({"Stocks": stocks,"Prices": prices}, headers="keys", tablefmt="simple",showindex=True, disable_numparse=True,stralign="left",numalign="right")))

                trader.newsignalstocklist = [stock.strip() for stock in data['stocks'].split(',')]#[num for num in data['stocks'] if num not in trader.currentstocklist]
                try:

                    #stock=[num for num in stock if num not in trader.currentstocklist]
                    #base_url = f"https://api.telegram.org/bot5386609048:AAF_BZIT-lTm_moW46Srs44aP2_I_xNKunw/sendMessage?chat_id=-{chatid}&text={g}"
                    base_url = f"https://api.telegram.org/bot{botcode}/sendMessage?chat_id=-{chatid}&text={g}"
                    print(requests.get(base_url))
                except:
                    print('No stock')
                    pass
            else:
                shock=[num for num in shock if num not in trader.currentstocklist]
                stocks=[stock.strip() for stock in data['stocks'].split(',')][-25:]
                k=[num for num in stocks if num not in trader.currentstocklist][-25:]
                prices=[float(stock.strip()) for stock in data['trigger_prices'].split(',')]
                for i in range(0,len(stocks)):
                    if not stockstoday_collection.find_one({'date': str(datetime.datetime.now().date()), 'stocks': stocks[i]}):
                        stockstoday_collection.insert_one({'date':str(datetime.datetime.now().date()),'stocks':stocks[i],'time':str(datetime.datetime.now().time()),'prices':prices[i]})
                g=(str(tabulate({"Stocks": stocks,"Prices": prices}, headers="keys", tablefmt="simple",showindex=True, disable_numparse=True,stralign="left",numalign="right")))
                try:
                    #stock=[num for num in stock if num not in trader.currentstocklist]
                    #base_url = f"https://api.telegram.org/bot5386609048:AAF_BZIT-lTm_moW46Srs44aP2_I_xNKunw/sendMessage?chat_id=-{chatid}&text={g}"
                    base_url = f"https://api.telegram.org/bot{botcode}/sendMessage?chat_id=-{chatid}&text={g}"
                    print(requests.get(base_url))
                except:
                    print('No stock')
                    pass
                trader.newsignalstocklist = [num for num in shock if num not in trader.currentstocklist]
            #send_order(data)
            return '', 200
        else:
            abort(403)
    else:
        abort(400)
@app.route('/stocks')
def stockslist():
    # Get date parameter from query string (if present)unique_dates
    if 'username' not in session:
        return redirect(url_for('login'))
    sub=subscriptionperiod_collection.find_one({'user':session['username']})
    usersubscri=datetime.datetime.strptime(sub['end'], '%Y-%m-%d')+datetime.timedelta(days=1) >=datetime.datetime.now()
    if usersubscri:
        sample_data=list(stockstoday_collection.find().sort('_id', -1).limit(50))
        unique_dates = list(stockstoday_collection.distinct('date'))
        if len(unique_dates)==0:
            unique_dates=[str(datetime.datetime.now().date())]    
        if request.args.get('date'):
            selected_date = request.args.get('date')
        else:
            selected_date=unique_dates[-1]
        if selected_date:
            sample_data=list(stockstoday_collection.find({'date':selected_date}).sort('_id', -1).limit(50))
            filtered_data = [entry for entry in sample_data if entry['date'] == selected_date]
        else:
            
            filtered_data = sample_data
        return render_template('stockslist.html', data=filtered_data,dates=unique_dates,selected_date=selected_date)
    else:
        return redirect(url_for('index'))

@app.route('/prices')
def prices():
    return jsonify(trader.prices)

fileUrl ='https://assets.upstox.com/market-quote/instruments/exchange/complete.csv.gz'
symboldf = pd.read_csv(fileUrl)
symboldf=symboldf[(symboldf['name'].isin(['NIFTY','BANKNIFTY'])) &(symboldf['option_type']!='FF')]
symboldf['expiry'] = pd.to_datetime(symboldf['expiry'])#.apply(lambda x: x.date())   
symboldf = symboldf.sort_values(by='expiry', ascending=True)

symboldf['MainSymbol']=symboldf['name']+' '+symboldf['strike'].astype(int).astype(str)+' '+symboldf['option_type']+' '+symboldf['expiry'].dt.strftime('%d %b %Y').astype(str)
tradingsymbols=list(symboldf['MainSymbol'])
@app.route('/tradesymbols')
def tradesymbols():
    return jsonify(tradingsymbols)
@app.route('/testoptions')
def testoptions():
    return render_template('testoptions.html')
@app.route('/pos')
def pos():
    j = []
    for i in (trader.trades):
        j.append( i.__dict__)
    return str(j)

def historicalbacktestget_data(user,cd,nd):

    data = opositions_collection.find({"user":user,"status":"close","time": {"$gte": cd, "$lte": nd} }, {'_id': 0}).sort('_id', -1)#.skip(skip).limit(PER_PAGE)
    #print(data)
    datas=[]
    pnl=0
    for i in data:
        gmt_offset = datetime.timedelta(hours=5, minutes=30)
        i['time'] = str((datetime.datetime.utcfromtimestamp(i['time']) + gmt_offset).time())
        i['exittime'] = str((datetime.datetime.utcfromtimestamp(i['exittime']) + gmt_offset).time())
        datas.append(i)
        pnl=pnl+i['pnl']
    return datas,pnl#list(data)
@app.route('/historicalbacktest')
def historicalbacktest():
    if 'username' not in session:
        return redirect(url_for('login'))
    
    # Get the date parameter from the request
    start_selected_date = request.args.get('date')

    if request.args.get('start_date'):
        start_selected_date = request.args.get('start_date')
    else:
        start_selected_date=str(datetime.datetime.now().date())



    # Check if selected_date is not None before parsing it
    if start_selected_date:
        try:
            date = datetime.datetime.strptime(start_selected_date, "%Y-%m-%d")
        except ValueError:
            return "Invalid date format. Please use YYYY-MM-DD."
    else:
        # If selected_date is None, use the current date
        date = datetime.datetime.now()

    end_selected_date = request.args.get('end_date')

    if request.args.get('end_date'):
        end_selected_date = request.args.get('end_date')
    else:
        end_selected_date=str(datetime.datetime.now().date())



    # Check if selected_date is not None before parsing it
    if end_selected_date:
        try:
            date1 = datetime.datetime.strptime(end_selected_date, "%Y-%m-%d")+ datetime.timedelta(days=1)
        except ValueError:
            return "Invalid date format. Please use YYYY-MM-DD."
    else:
        # If selected_date is None, use the current date
        date1 = datetime.datetime.now()+ datetime.timedelta(days=1)

    # Add one day
    currentday = date.timestamp()
    next_day = date + datetime.timedelta(days=1)
    # Convert to timestamp
    timestamp_next_day = next_day.timestamp()

    data ,pnl= historicalbacktestget_data(session['username'], int(date.timestamp()),  int(date1.timestamp()))
    return render_template('historicalbacktest.html', data=data, selected_start_date=start_selected_date, selected_end_date=end_selected_date,pnl=pnl)
def mainhistoricalbacktestget_data(user,cd,nd):

    data = opositions_collection.find({"user":user,"status":"close","time": {"$gte": cd, "$lte": nd} }, {'_id': 0}).sort('_id', -1)#.skip(skip).limit(PER_PAGE)
    #print(data)
    return list(data)
@app.route('/mainhistoricalbacktest')
def mainhistoricalbacktest():

    selected_date = request.args.get('date')

    # Check if selected_date is not None before parsing it
    if request.args.get('date'):
        selected_date = request.args.get('date')
    else:
        selected_date=str(datetime.datetime.now().date())
    if selected_date:
        try:
            date = datetime.datetime.strptime(selected_date, "%Y-%m-%d")
        except ValueError:
            return "Invalid date format. Please use YYYY-MM-DD."
    else:
        # If selected_date is None, use the current date
        date = datetime.datetime.now()
    currentday=date.timestamp()
    next_day = date + datetime.timedelta(days=1)
    timestamp_next_day = next_day.timestamp()
    data = mainhistoricalbacktestget_data("kinguniverse129",currentday,timestamp_next_day)
    return render_template('mainhistoricalbacktest.html', data=data,selected_date=selected_date)

@app.route('/orders')
def order_table():
    j=[]
    orders = list(positions_collection.find())
    for k in orders:
        j.append(k)
    return str(j)





def get_nse_symbols():
    dr = pd.read_csv('sec_bhavdata_full_23082023.csv')
    symbols = list(dr['SYMBOL'])
    return symbols

@app.route("/tank", methods=["POST", "GET"])
def tank():
    print((request.form))
    nse_symbols=[]
    nse_symbols = get_nse_symbols()
    index_symbols=['NIFTY CONSUMPTION',
                    'NIFTY FMCG',                 'INDIA VIX',                 'NIFTY METAL','NIFTY50 PR 1X INV',
                    'NIFTY50 DIV POINT',                'NIFTY100 LIQ 15',
                    'NIFTY50 TR 1X INV',            'NIFTY FINSRV25 50',
                    'NIFTY BANK',                 'NIFTY PSU BANK',
                    'NIFTY SERV SECTOR',                 'NIFTY GS 10YR CLN',
                    'NIFTY GS 11 15YR',                 'NIFTY50 PR 2X LEV',
                    'NIFTY 100',                 'NIFTY SMLCAP 250',
                    'NIFTY SMLCAP 100',                 'NIFTY 500',
                    'NIFTY MID LIQ 15',                 'NIFTY IND DIGITAL',
                    'NIFTY DIV OPPS 50',                 'NIFTY MEDIA',
                    'NIFTY REALTY',                 'NIFTY HEALTHCARE',
                    'NIFTY NEXT 50',                 'NIFTY IT',
                    'NIFTY PSE',                 'NIFTY GS COMPSITE',
                    'NIFTY COMMODITIES',                 'NIFTY100 LOWVOL30',
                    'NIFTY GS 10YR',                 'NIFTY PVT BANK',
                    'NIFTY100 ESG',                 'NIFTY MICROCAP250',
                    'NIFTY M150 QLTY50',                 'NIFTY SMLCAP 50',                 'NIFTY CPSE',                 'NIFTY50 EQL WGT',                 'NIFTY INDIA MFG',                 'NIFTY 50',                 'NIFTY100 EQL WGT',                 'NIFTY200 QUALTY30',                 'NIFTY200MOMENTM30',                 'NIFTY100ESGSECLDR',                 'NIFTY50 VALUE 20',                 'NIFTY100 QUALTY30',                 'NIFTY MIDSML 400',                 'NIFTY ALPHALOWVOL',                 'NIFTY CONSR DURBL',                 'NIFTY GS 8 13YR',                 'NIFTY MIDCAP 50',                 'NIFTY OIL AND GAS',                 'NIFTY MNC',                 'NIFTY MIDCAP 100',                 'NIFTY50 TR 2X LEV',                 'NIFTY GS 15YRPLUS',                 'NIFTY 200',                 'NIFTY PHARMA',                 'NIFTY LARGEMID250',                 'NIFTY MIDCAP 150',                 'NIFTY GS 4 8YR',                 'NIFTY AUTO',                 'NIFTY GROWSECT 15',                 'NIFTY FIN SERVICE',                 'NIFTY INFRA',                 'NIFTY MID SELECT',                 'NIFTY TOTAL MKT',                 'NIFTY500 MULTICAP',                 'NIFTY ENERGY',                 'NIFTY ALPHA 50'
                    ]

    return render_template('test.html',nse_symbols=nse_symbols,index_symbols=index_symbols, action_url=url_for('tank'))



@app.route('/users', methods=['GET'])
def get_users():
    users = list(users_collection.find())
    #users = list(users.find())
    for i in range(0,len(users)):
        users[i]['_id']=str(users[i]['_id'])
    return render_template('users.html', users=users)

# Update operation for users
@app.route('/update_user/<user_id>', methods=['GET', 'POST'])
def update_user(user_id):
    if request.method == 'GET':
        user = users_collection.find_one({"_id": ObjectId(user_id)})
        return render_template('update_user.html', user=user)

    if request.method == 'POST':
        data = {
            "username": request.form['username'],
            "email": request.form['email'],
            "mobile": request.form['mobile']
        }
        users_collection.update_one({"_id": ObjectId(user_id)}, {"$set": data})
        return redirect(url_for('get_users'))

# Delete operation for users
@app.route('/delete_user/<user_id>', methods=['GET'])
def delete_user(user_id):
    users_collection.delete_one({"_id": ObjectId(user_id)})
    return redirect(url_for('get_users'))
@app.route('/apis', methods=['GET'])
def get_apis():
    apis = list(apikeys_collection.find())
    for i in range(0,len(apis)):
        apis[i]['_id']=str(apis[i]['_id'])
    return render_template('apis.html', apis=apis)
@app.route('/strategys', methods=['GET'])
def get_strategy():
    strategy= list(strategy_collection.find({'$or': [{'status': {'$in': ['opened', 'paused']}}]}))
    for i in range(0,len(strategy)):
        strategy[i]['_id']=str(strategy[i]['_id'])
    return render_template('strategyslist.html', strategy=strategy)

# Update operation for APIs
@app.route('/update_api/<api_id>', methods=['GET', 'POST'])
def update_api(api_id):
    if request.method == 'GET':
        api = apikeys_collection.find_one({"_id": ObjectId(api_id)})
        return render_template('update_api.html', api=api)

    if request.method == 'POST':
        data = {
            "apikey": request.form['apikey'],
            "apisecret": request.form['apisecret'],
            "user": request.form['user']
        }
        apikeys_collection.update_one({"_id": ObjectId(api_id)}, {"$set": data})
        return redirect(url_for('get_apis'))

# Delete operation for APIs
@app.route('/delete_api/<api_id>', methods=['GET'])
def delete_api(api_id):
    apikeys_collection.delete_one({"_id": ObjectId(api_id)})
    return redirect(url_for('get_apis'))

@app.route('/admin')
def admin():
    if 'username' not in session:
        return redirect(url_for('login'))

    userdata = users_collection.find_one({'username': session['username']})
    if 'admin' in list(userdata.keys()):
        adminuser=userdata['admin']
    else:
        return redirect(url_for('index'))
    adminco=list(admincontrol_collection.find())
    users=list(users_collection.find())
    strategyco=list(strategyinput_collection.find())
    return render_template('admin.html',controls=adminco,users=users,strategyco=strategyco)


def search_word_in_variable(word):
    client = pymongo.MongoClient('mongodb://localhost:27017', maxPoolSize=5)
    db = client["demo"]
    collections = [
        db["users"],
        db["apis"],
        db['subscriptionperiod']
    ]

    results = {}

    for collection in collections:
        cursor = collection.find()
        results[collection.name] = []

        for document in cursor:
            # Convert ObjectId to a string
            document['_id'] = str(document['_id'])
            for key, value in document.items():
                if isinstance(value, str) and word in value:
                    results[collection.name].append(document)
 
    return results

@app.route('/subscription', methods=['GET', 'POST'])
def get_subscriptions():
    userdata = users_collection.find_one({'username': session['username']})
    if 'admin' in list(userdata.keys()):
        adminuser=userdata['admin']
    else:
        return redirect(url_for('index'))
    subscriptions = list(subscriptionperiod_collection.find())
    for i in range(0,len(subscriptions)):
        subscriptions[i]['_id']=str(subscriptions[i]['_id'])
    return render_template('subscriptions.html', subscriptions=subscriptions)

# Create operation
@app.route('/create_subscription', methods=['POST'])
def create_subscription():
    userdata = users_collection.find_one({'username': session['username']})
    if 'admin' in list(userdata.keys()):
        adminuser=userdata['admin']
    else:
        return redirect(url_for('index'))
    user = request.form['user']
    start = request.form['start']
    end = request.form['end']
    subtype = request.form['subtype']

    subscription_data = {
        'user': user,
        'start': start,
        'end': end,
        'subtype': subtype
    }

    subscriptionperiod_collection.insert_one(subscription_data)
    return redirect(url_for('get_subscriptions'))
    

@app.route('/update_subscription/<subscription_id>', methods=['GET', 'POST'])
def update_subscription(subscription_id):
    userdata = users_collection.find_one({'username': session['username']})
    if 'admin' in list(userdata.keys()):
        adminuser=userdata['admin']
    else:
        return redirect(url_for('index'))
    if request.method == 'GET':
        subscription = subscriptionperiod_collection.find_one({"_id": ObjectId(subscription_id)})
        return render_template('update_subscription.html', subscription=subscription)

    if request.method == 'POST':
        data = {
            "start": request.form['start'],
            "end": request.form['end'],
            "subtype": request.form['subtype']
        }
        subscriptionperiod_collection.update_one({"_id": ObjectId(subscription_id)}, {"$set": data})
        return redirect(url_for('get_subscriptions'))

# Delete operation
@app.route('/delete_subscription/<subscription_id>', methods=['GET'])
def delete_subscription(subscription_id):
    userdata = users_collection.find_one({'username': session['username']})
    if 'admin' in list(userdata.keys()):
        adminuser=userdata['admin']
    else:
        return redirect(url_for('index'))
    subscriptionperiod_collection.delete_one({'_id': ObjectId(subscription_id)})
    return redirect(url_for('get_subscriptions'))

@app.route('/')
def index():
    #print(session)
    #print(session['username'])
    if 'username' not in session:
        return redirect(url_for('login'))
    apikey = apikeys_collection.find_one({'user': session['username']})
    userdata = users_collection.find_one({'username': session['username']})
    adminuser=False
    if 'admin' in list(userdata.keys()):
        adminuser=userdata['admin']
    equity=False
    if 'equity' in list(userdata.keys()):
        equity=True
    if not apikey:
        return redirect(url_for('add_apikey_form'))
    orders = list(orders_collection.find({'user':session['username']}))
    ords=[]
    closeords=[]
    for order in orders:
        if 'exittime' not in list(order.keys()):
            order['exittime']=int(order['time'])
            orders_collection.update_one({'entry_id': order['entry_id']}, {'$set': order })
        if order['status']=='opened':
            order["entry_id"] = datetime.datetime.fromtimestamp(int(order["entry_id"])).strftime('%Y-%m-%d %H:%M:%S')
            ords.append(order)
        else:
            order["entry_id"] = datetime.datetime.fromtimestamp(int(order["entry_id"])).strftime('%Y-%m-%d %H:%M:%S')
            closeords.append(order)
    

    j = []
    k = []
    positions=list(positions_collection.find({'user':session['username']}))
    strategy = list(strategy_collection.find({'user': session['username'], 'status': {'$in': ['opened', 'paused']}}))
    opositions = list(opositions_collection.find({'user': session['username'],'decision':'intrade', 'status': {'$in': ['open']}}))
    userlog=False
    if session['username'] in trader.userloggedin:
        userlog=True


    strategys=[]
    for i in strategy:
        i['time']=datetime.datetime.fromtimestamp(int(i["time"])).strftime('%Y-%m-%d %H:%M:%S')
        strategys.append(i)

    for i in positions:
        #i["entry_id"] = datetime.datetime.fromtimestamp(
        #    int(i["entry_id"])).strftime('%Y-%m-%d %H:%M:%S')
        if 'exittime' not in list(i.keys()):
            i['exittime']=int(i['time'])
            positions_collection.update_one({'entry_id': i['entry_id']}, {'$set': i })
        if i['status']=='open':
            i["time"] = datetime.datetime.fromtimestamp(int(i["time"])).strftime('%Y-%m-%d %H:%M:%S')
            j.append(i)
        else:
            i["time"] = datetime.datetime.fromtimestamp(int(i["time"])).strftime('%Y-%m-%d %H:%M:%S')
            i["exittime"] = datetime.datetime.fromtimestamp(int(i["exittime"])).strftime('%Y-%m-%d %H:%M:%S')
            k.append(i)
    #subscribe_user = subscriptionperiod_collection.find_one({'user':session['username']})
    sub=subscriptionperiod_collection.find_one({'user':session['username']})
    if not sub:
        today_date = datetime.datetime.now().date()
        future_date = today_date + datetime.timedelta(days=freeday)
        ftoday=today_date.strftime('%Y-%m-%d')
        ffuture=future_date.strftime('%Y-%m-%d')
        ser={'user':session['username'],'start':ftoday,'end':ffuture,'subtype':"free"}
        subscriptionperiod_collection.insert_one(ser)
    sub=subscriptionperiod_collection.find_one({'user':session['username']})
    usersubscri=datetime.datetime.strptime(sub['end'], '%Y-%m-%d')+datetime.timedelta(days=1) >=datetime.datetime.now()
    
    return render_template('crud_order_table.html', orders=ords,closedorders=closeords,positions=j,closedpositions=k,user=session['username'],strategy=strategys,opositions=opositions,fixed=True,userlog=userlog,usersubscri=usersubscri,userexpiry=sub['end'],adminuser=adminuser,equity=equity)


@app.route('/getrecords', methods=['POST'])
def get_records():
    # Get the search term from the request data
    print(request.form)
    search_term = request.form.get('searchTerm', '')
    print(search_term)

    # Call the search function with the provided search term
    search_results = search_word_in_variable(search_term)

    # Convert results to JSON with ObjectId serialization
    json_results = json_util.dumps(search_results)

    # Return the results as JSON
    print(json_results)
    return json_results


@app.route("/get_order_entry_ids")
def get_order_entry_ids():
    return jsonify({"order_entry_ids": list(trader.positions.keys())})

@app.route("/get_all_position")
def get_all_position():
    if 'username' not in session:
        return redirect(url_for('login'))
    g=list(opositions_collection.find({'user': session['username'], 'status': {'$in': ['open']}}))
    l=[]
    for i in g:
        del i['_id']
        l.append(i)
    return jsonify(g)

@app.route("/get_position_entry_ids")
def get_position_entry_ids():
    if 'username' not in session:
        return redirect(url_for('login'))
    g=list(opositions_collection.find({'user': session['username'], 'status': {'$in': ['open']}}))
    l=[]
    for i in g:
        l.append(i['entry_id'])
    return jsonify({"position_entry_ids": l})

@app.route("/get_pnl_current_price/<string:entry_id>")
def get_pnl_current_price(entry_id):
    if entry_id in list(trader.positions.keys()):
        if 'XMLHttpRequest' in request.headers.get('X-Requested-With'):
            pnl_value=trader.positions[entry_id]['pnl']
            current_price_value=trader.prices[trader.positions[entry_id]['symbol']]
            option_price_value=trader.positions[entry_id]['optionexit']
            return jsonify({"pnl": pnl_value, "current_price": current_price_value,"option_price":option_price_value})
    elif entry_id in list(trader.closedpositions.keys()):
        pnl_value=trader.closedpositions[entry_id]['pnl']
        current_price_value=trader.prices[trader.closedpositions[entry_id]['symbol']]
        option_price_value=trader.closedpositions[entry_id]['optionexit']
        return jsonify({"pnl": pnl_value, "current_price": current_price_value,"option_price":option_price_value})
    else:
        return jsonify({"pnl": 0, "current_price": 0,"option_price":0})
        

@app.route("/get_position_pnl_current_price/<int:entry_id>")
def get_position_pnl_current_price(entry_id):
    if 'username' not in session:
        return redirect(url_for('login'))
    j=opositions_collection.find_one({'time':entry_id})
    #print('halwa')
    #print(j)
    if j:
        pnl_value=j['pnl']
        current_price_value=j['current_price']
        option_price_value=j['optionexit']
        #print(j)
        return jsonify({"pnl": pnl_value, "current_price": current_price_value,"option_price":option_price_value})
        #return jsonify({"pnl": 3333, "current_price":78888 ,"option_price":44444})
    else:
        return jsonify({"pnl": 0, "current_price": 0,"option_price":0})
   










        
@app.route('/edit_position_form/<string:position_time>')
def edit_position_form(position_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    order = positions_collection.find_one({'entry_id': position_time})
    return render_template('add_edit_position1.html', order=order, action_url=url_for('edit_position', position_time=position_time))


@app.route('/edit_position/<string:position_time>', methods=['POST'])
def edit_position(position_time):
    k = (dict(request.form))
    del k['_id']
    pos={'user':str(k['user']),'time':int(k['time']),'entry_id':int(k['entry_id']),'symbol':k['symbol'],'entry_price':float(k['entry_price']),'side':k['side'],'tp_1':float(k['tp_1']),
                            'tp_2':float(k['tp_2']),'trail':k['trail'],'comparator_type':k['comparator_type'],'track':k['track'], 'tsl':float(k['tsl']),'sl':float(k['sl']),'status':k['status'],'pnl':float(k['pnl']),'lot':float(k['lot']),'initial_lot':float(k['initial_lot']),
                            'optionentry':float(k['optionentry']),'optionexit':float(k['optionexit']),'optionlot':int(k['optionlot']),
                            'optionname':str(k['optionname']), 'pnlhalf':k['pnlhalf'],"decision":k['decision']}
    trader.positions[int(k['entry_id'])]=pos
    positions_collection.update_one({'entry_id': int(k['entry_id'])}, {'$set': pos})
    return redirect(url_for('index'))
@app.route('/delete_oposition/<string:position_time>')
def delete_oposition(position_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    #trader.positions[int(position_time)]['decision']='exitit'
    opositions_collection.update_one({'entry_id': int(position_time),'user':session['username'],'status':"open"}, {'$set':{'decision':'exitit'}})
    return redirect(url_for('index'))
@app.route('/delete_position/<string:position_time>')
def delete_position(position_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    #trader.positions[int(position_time)]['decision']='exitit'
    positions_collection.update_one({'entry_id': position_time}, {'$set': j.__dict__})
    return redirect(url_for('index'))


@app.route('/add_order_form')
def add_order_form():
    if 'username' not in session:
        return redirect(url_for('login'))
    return render_template('add_edit_order1.html', action_url=url_for('add_order'))
@app.route('/add_new_order_form')
def add_new_order_form():
    if 'username' not in session:
        return redirect(url_for('login'))
    
    return render_template('add_edit_neworder.html', action_url=url_for('add_new_order'))

@app.route('/add_fractal_order_form')
def add_fractal_order_form():
    if 'username' not in session:
        return redirect(url_for('login'))
    
    return render_template('add_edit_fractalorder.html' ,action_url=url_for('add_fractal_order'))
@app.route('/add_fractalnubia_order_form')
def add_fractalnubia_order_form():
    if 'username' not in session:
        return redirect(url_for('login'))
    
    return render_template('add_edit_fractalnubiaorder.html',symbols=trader.Mcxlist, action_url=url_for('add_fractalnubia_order'))


@app.route('/add_fractalnubiatime_order_form')
def add_fractalnubiatime_order_form():
    if 'username' not in session:
        return redirect(url_for('login'))
    
    return render_template('add_edit_fractalnubiatimeorder.html',symbols=trader.Mcxlist,swap=trader.rvt, action_url=url_for('add_fractalnubiatime_order'))

@app.route('/add_fractalnubiatimehedge_order_form')
def add_fractalnubiatimehedge_order_form():
    if 'username' not in session:
        return redirect(url_for('login'))
    
    return render_template('add_edit_fractalnubiatimehedgeorder.html',symbols=trader.Mcxlist,row_count=5, action_url=url_for('add_fractalnubiatimehedge_order'))

@app.route('/add_fractalnubiatimehedgeoption_order_form')
def add_fractalnubiatimehedgeoption_order_form():
    if 'username' not in session:
        return redirect(url_for('login'))
    
    return render_template('add_edit_fractalnubiatimehedgeoptionorder.html',symbols=trader.Mcxlist,row_count=5, action_url=url_for('add_fractalnubiatimehedgeoption_order'))

@app.route('/add_wma_order_form')
def add_wma_order_form():
    if 'username' not in session:
        return redirect(url_for('login'))
    
    return render_template('add_edit_wmaorder.html',symbols=trader.Mcxlist,row_count=5, action_url=url_for('add_wma_order'))

@app.route('/add_fractalhedge_order_form')
def add_fractalhedge_order_form():
    if 'username' not in session:
        return redirect(url_for('login'))
    
    return render_template('add_edit_fractalhedgeorder.html', action_url=url_for('add_fractalhedge_order'))

@app.route('/add_ssalgo_form')
def add_ssalgo_form():
    if 'username' not in session:
        return redirect(url_for('login'))
    sub=subscriptionperiod_collection.find_one({'user':session['username']})
    usersubscri=datetime.datetime.strptime(sub['end'], '%Y-%m-%d')+datetime.timedelta(days=1) >=datetime.datetime.now()
    return render_template('add_ssalgo_form.html', action_url=url_for('add_ssalgo',usersubscri=usersubscri))

@app.route('/add_ssalgo_fut_form')
def add_ssalgo_fut_form():
    if 'username' not in session:
        return redirect(url_for('login'))
    sub=subscriptionperiod_collection.find_one({'user':session['username']})
    usersubscri=datetime.datetime.strptime(sub['end'], '%Y-%m-%d')+datetime.timedelta(days=1) >=datetime.datetime.now()
    return render_template('add_ssalgo_fut_form.html', action_url=url_for('add_fut_ssalgo',usersubscri=usersubscri))


@app.route('/add_ssequity_fut_form')
def add_ssequity_fut_form():
    if 'username' not in session:
        return redirect(url_for('login'))
    sub=subscriptionperiod_collection.find_one({'user':session['username']})
    usersubscri=datetime.datetime.strptime(sub['end'], '%Y-%m-%d')+datetime.timedelta(days=1) >=datetime.datetime.now()
    return render_template('add_ssequity_fut_form.html', action_url=url_for('add_fut_ssequity',usersubscri=usersubscri))

@app.route('/add_rf_form')
def add_rf_form():
    if 'username' not in session:
        return redirect(url_for('login'))
    sub=subscriptionperiod_collection.find_one({'user':session['username']})
    usersubscri=datetime.datetime.strptime(sub['end'], '%Y-%m-%d')+datetime.timedelta(days=1) >=datetime.datetime.now()
    return render_template('add_rf_form.html', action_url=url_for('add_rf',usersubscri=usersubscri))
@app.route('/add_rf', methods=['POST'])
def add_rf():
    if 'username' not in session:
        return redirect(url_for('login'))
    if request.form:
        k=dict(request.form)
        print(k)
        k['user']=session['username']
        users = db['users']
        user = users.find_one({'username' : k['user']})
        k['botcode']='{}_{}_{}_{}'.format(k['botname'],str(user['_id']),int(datetime.datetime.now().timestamp()),user['mobile'])
        print(k['botcode'])
        j=RF_mode(k)

        strategy_collection.insert_one(j.__dict__)
        return redirect(url_for('index'))

@app.route('/add_ssequity_form')
def add_ssequity_form():
    if 'username' not in session:
        return redirect(url_for('login'))
    sub=subscriptionperiod_collection.find_one({'user':session['username']})
    usersubscri=datetime.datetime.strptime(sub['end'], '%Y-%m-%d')+datetime.timedelta(days=1) >=datetime.datetime.now()
    return render_template('add_ssequity_form.html', action_url=url_for('add_ssequity',usersubscri=usersubscri))


@app.route('/add_ssequity_eq_form')
def add_ssequity_eq_form():
    if 'username' not in session:
        return redirect(url_for('login'))
    sub=subscriptionperiod_collection.find_one({'user':session['username']})
    usersubscri=datetime.datetime.strptime(sub['end'], '%Y-%m-%d')+datetime.timedelta(days=1) >=datetime.datetime.now()
    return render_template('add_ssequity_eq_form.html', action_url=url_for('add_eq_ssequity',usersubscri=usersubscri))

@app.route('/add_ssequityfno_eq_form')
def add_ssequityfno_eq_form():
    if 'username' not in session:
        return redirect(url_for('login'))
    sub=subscriptionperiod_collection.find_one({'user':session['username']})
    usersubscri=datetime.datetime.strptime(sub['end'], '%Y-%m-%d')+datetime.timedelta(days=1) >=datetime.datetime.now()
    return render_template('add_ssequityfno_eq_form.html', action_url=url_for('add_eq_ssequityfno',usersubscri=usersubscri))







@app.route('/add_ssauto_form')
def add_ssauto_form():
    if 'username' not in session:
        return redirect(url_for('login'))
    sub=subscriptionperiod_collection.find_one({'user':session['username']})
    usersubscri=datetime.datetime.strptime(sub['end'], '%Y-%m-%d')+datetime.timedelta(days=1) >=datetime.datetime.now()
    return render_template('add_ssauto_form.html', action_url=url_for('add_ssauto',usersubscri=usersubscri))

@app.route('/add_ssauto_fut_form')
def add_ssauto_fut_form():
    if 'username' not in session:
        return redirect(url_for('login'))
    sub=subscriptionperiod_collection.find_one({'user':session['username']})
    usersubscri=datetime.datetime.strptime(sub['end'], '%Y-%m-%d')+datetime.timedelta(days=1) >=datetime.datetime.now()
    return render_template('add_ssauto_fut_form.html', action_url=url_for('add_fut_ssauto',usersubscri=usersubscri))


@app.route('/add_sstrike_form')
def add_sstrike_form():
    if 'username' not in session:
        return redirect(url_for('login'))
    sub=subscriptionperiod_collection.find_one({'user':session['username']})
    usersubscri=datetime.datetime.strptime(sub['end'], '%Y-%m-%d')+datetime.timedelta(days=1) >=datetime.datetime.now()
    return render_template('add_sstrike_form.html', action_url=url_for('add_sstrike',usersubscri=usersubscri))

@app.route('/add_ema_form')
def add_ema_form():
    if 'username' not in session:
        return redirect(url_for('login'))
    sub=subscriptionperiod_collection.find_one({'user':session['username']})
    usersubscri=datetime.datetime.strptime(sub['end'], '%Y-%m-%d')+datetime.timedelta(days=1) >=datetime.datetime.now()
    return render_template('add_ema_form.html', action_url=url_for('add_ema',usersubscri=usersubscri))


@app.route('/add_pema_form')
def add_pema_form():
    if 'username' not in session:
        return redirect(url_for('login'))
    sub=subscriptionperiod_collection.find_one({'user':session['username']})
    usersubscri=datetime.datetime.strptime(sub['end'], '%Y-%m-%d')+datetime.timedelta(days=1) >=datetime.datetime.now()
    return render_template('add_pema_form.html', action_url=url_for('add_pema',usersubscri=usersubscri))



@app.route('/add_ema1_form')
def add_ema1_form():
    if 'username' not in session:
        return redirect(url_for('login'))
    sub=subscriptionperiod_collection.find_one({'user':session['username']})
    usersubscri=datetime.datetime.strptime(sub['end'], '%Y-%m-%d')+datetime.timedelta(days=1) >=datetime.datetime.now()
    return render_template('add_ema1_form.html', action_url=url_for('add_ema',usersubscri=usersubscri))

@app.route('/add_ema_fut_form')
def add_ema_fut_form():
    if 'username' not in session:
        return redirect(url_for('login'))
    sub=subscriptionperiod_collection.find_one({'user':session['username']})
    usersubscri=datetime.datetime.strptime(sub['end'], '%Y-%m-%d')+datetime.timedelta(days=1) >=datetime.datetime.now()
    return render_template('add_ema_fut_form.html', action_url=url_for('add_fut_ema',usersubscri=usersubscri))

@app.route('/edit_admin_strategy_form/<string:order_time>')
def edit_admin_strategy_form(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    userdata = users_collection.find_one({'username': session['username']})
    if 'admin' in list(userdata.keys()):
        adminuser=userdata['admin']
    else:
        return redirect(url_for('index'))

    order = strategy_collection.find_one({'botcode': str(order_time)})
    url='edit_admin_'+order['strategy'].lower()
    algo=order['strategy'].lower()
    if not 'equity' in algo:
        if 'onspot' in list(order.keys()):
            page='add_{}_fut_form.html'.format(algo)
        else:
            page='add_{}_form.html'.format(algo)
    else:
        page='add_{}_eq_form.html'.format(algo)
    return render_template(page, order=order, action_url=url_for(url, order_time=order_time))


@app.route('/edit_strategy_form/<string:order_time>')
def edit_strategy_form(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    print(order_time)
    order = strategy_collection.find_one({'botcode': str(order_time),'user':session['username']})
    print(order)
    url='edit_'+order['strategy'].lower()
    algo=order['strategy'].lower()
    if 'eorder' in algo and len(algo)==len('eorder') :
        page='add_edit_neworder.html'
    else:

        if 'ssequity' in algo:
            page='add_{}_eq_form.html'.format(algo)
        elif 'FRACTALHEDGEORDER'.lower() in algo:
            page="add_edit_fractalhedgeorder.html"
        elif 'FRACTALNUBIAORDER'.lower() in algo:
            page="add_edit_fractalnubiaorder.html"
        elif 'FRACTALNUBIATIMEORDER'.lower() in algo:
            page="add_edit_fractalnubiatimeorder.html"
        elif 'FRACTALNUBIATIMEHEDGEORDER'.lower() in algo:
            page="add_edit_fractalnubiatimehedgeorder.html"
        elif 'FRACTALNUBIATIMEHEDGEOPTIONORDER'.lower() in algo:
            page="add_edit_fractalnubiatimehedgeoptionorder.html"
        elif 'fractalorder' in algo:
            page="add_edit_fractalorder.html"
        elif 'WMAORDER'.lower() in algo:
            page="add_edit_wmaorder.html"

        else:
            if 'onspot' in list(order.keys()):
                page='add_{}_fut_form.html'.format(algo)
            else:
                page='add_{}_form.html'.format(algo)
    print(page)
    print(url)
    return render_template(page, order=order, action_url=url_for(url, order_time=order_time))

@app.route('/edit_strategyinput_form/<string:order_time>')
def edit_strategyinput_form(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    userdata = users_collection.find_one({'username': session['username']})
    if 'admin' in list(userdata.keys()):
        adminuser=userdata['admin']
    else:
        return redirect(url_for('index'))
    order = strategyinput_collection.find_one({'strategy': order_time})
    return render_template('add_strategyinput_form.html', order=order, action_url=url_for('edit_strategyinput', order_time=order_time))
@app.route('/edit_admin_rf/<string:order_time>', methods=['POST'])
def edit_admin_rf(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    userdata = users_collection.find_one({'username': session['username']})
    if 'admin' in list(userdata.keys()):
        adminuser=userdata['admin']
    else:
        return redirect(url_for('index'))
    k = (dict(request.form))
    gta=strategy_collection.find_one({'botcode': order_time})
    k['user']=gta['user']
    k['exittime']=int(datetime.datetime.now().timestamp())
    j = RF_mode(k)
    strategy_collection.update_one({'botcode': order_time}, {'$set': j.__dict__})
    
    return redirect(url_for('get_strategy'))


@app.route('/edit_order_form/<string:order_time>')
def edit_order_form(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    order = orders_collection.find_one({'time': order_time,'user':session['username']})
    return render_template('add_edit_order1.html', order=order, action_url=url_for('edit_order', order_time=order_time))

@app.route('/edit_eorder_form/<string:order_time>')
def edit_eorder_form(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    order = orders_collection.find_one({'botcode': order_time,'user':session['username']})
    return render_template('add_edit_neworder.html', order=order, action_url=url_for('edit_eorder', order_time=order_time))

@app.route('/edit_fractalorder_form/<string:order_time>')
def edit_fractalorder_form(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    order = orders_collection.find_one({'botcode': order_time,'user':session['username']})
    return render_template('add_edit_neworder.html', order=order, action_url=url_for('edit_fractalorder', order_time=order_time))

@app.route('/edit_fractalnubiaorder_form/<string:order_time>')
def edit_fractalnubiaorder_form(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    order = orders_collection.find_one({'botcode': order_time,'user':session['username']})
    return render_template('add_edit_fractalnubiaorder.html', order=order, action_url=url_for('edit_fractalnubiaorder', order_time=order_time))

@app.route('/edit_fractalnubiatimeorder_form/<string:order_time>')
def edit_fractalnubiatimeorder_form(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    order = orders_collection.find_one({'botcode': order_time,'user':session['username']})
    return render_template('add_edit_fractalnubiatimeorder.html', order=order, action_url=url_for('edit_fractalnubiatimeorder', order_time=order_time))

@app.route('/edit_wmaorder_form/<string:order_time>')
def edit_wmaorder_form(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    order = orders_collection.find_one({'botcode': order_time,'user':session['username']})
    return render_template('add_edit_wmaorder.html', order=order, action_url=url_for('edit_wmaorder', order_time=order_time))



@app.route('/edit_fractalnubiatimehedgeorder_form/<string:order_time>')
def edit_fractalnubiatimehedgeorder_form(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    order = orders_collection.find_one({'botcode': order_time,'user':session['username']})
    return render_template('add_edit_fractalnubiatimehedgeorder.html', order=order, action_url=url_for('edit_fractalnubiatimehedgeorder', order_time=order_time))


@app.route('/edit_fractalnubiatimehedgeoptionorder_form/<string:order_time>')
def edit_fractalnubiatimehedgeoptionorder_form(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    order = orders_collection.find_one({'botcode': order_time,'user':session['username']})
    return render_template('add_edit_fractalnubiatimehedgeoptionorder.html', order=order, action_url=url_for('edit_fractalnubiatimehedgeoptionorder', order_time=order_time))


@app.route('/add_ssalgo', methods=['POST'])
def add_ssalgo():
    if 'username' not in session:
        return redirect(url_for('login'))
    if request.form:
        k=dict(request.form)
        print(k)
        k['user']=session['username']
        users = db['users']
        user = users.find_one({'username' : k['user']})
        k['botcode']='{}_{}_{}_{}'.format(k['botname'],str(user['_id']),int(datetime.datetime.now().timestamp()),user['mobile'])
        print(k['botcode'])
        j=SSALGO_mode(k)

        strategy_collection.insert_one(j.__dict__)
        return redirect(url_for('index'))


@app.route('/add_fut_ssequity', methods=['POST'])
def add_fut_ssequity():
    if 'username' not in session:
        return redirect(url_for('login'))
    if request.form:
        k=dict(request.form)
        print(k)
        k['user']=session['username']
        users = db['users']
        user = users.find_one({'username' : k['user']})
        k['botcode']='{}_{}_{}_{}'.format(k['botname'],str(user['_id']),int(datetime.datetime.now().timestamp()),user['mobile'])
        print(k['botcode'])
        j=SSEQUITY_fut_mode(k)

        strategy_collection.insert_one(j.__dict__)
        return redirect(url_for('index'))

@app.route('/add_ssequity', methods=['POST'])
def add_ssequity():
    if 'username' not in session:
        return redirect(url_for('login'))
    if request.form:
        k=dict(request.form)
        print(k)
        k['user']=session['username']
        users = db['users']
        user = users.find_one({'username' : k['user']})
        k['botcode']='{}_{}_{}_{}'.format(k['botname'],str(user['_id']),int(datetime.datetime.now().timestamp()),user['mobile'])
        print(k['botcode'])
        j=SSEQUITY_mode(k)

        strategy_collection.insert_one(j.__dict__)
        return redirect(url_for('index'))

@app.route('/add_eq_ssequity', methods=['POST'])
def add_eq_ssequity():
    if 'username' not in session:
        return redirect(url_for('login'))
    if request.form:
        k=dict(request.form)
        print(k)
        k['user']=session['username']
        users = db['users']
        user = users.find_one({'username' : k['user']})
        k['botcode']='{}_{}_{}_{}'.format(k['botname'],str(user['_id']),int(datetime.datetime.now().timestamp()),user['mobile'])
        print(k['botcode'])
        j=SSEQUITY_EQ_mode(k)

        strategy_collection.insert_one(j.__dict__)
        return redirect(url_for('index'))
@app.route('/add_eq_ssequityfno', methods=['POST'])
def add_eq_ssequityfno():
    if 'username' not in session:
        return redirect(url_for('login'))
    if request.form:
        k=dict(request.form)
        print(k)
        k['user']=session['username']
        users = db['users']
        user = users.find_one({'username' : k['user']})
        k['botcode']='{}_{}_{}_{}'.format(k['botname'],str(user['_id']),int(datetime.datetime.now().timestamp()),user['mobile'])
        print(k['botcode'])
        j=SSEQUITYFNO_EQ_mode(k)

        strategy_collection.insert_one(j.__dict__)
        return redirect(url_for('index'))

@app.route('/add_sstrike', methods=['POST'])
def add_sstrike():
    if 'username' not in session:
        return redirect(url_for('login'))
    if request.form:
        k=dict(request.form)
        print(k)
        k['user']=session['username']
        users = db['users']
        user = users.find_one({'username' : k['user']})
        k['botcode']='{}_{}_{}_{}'.format(k['botname'],str(user['_id']),int(datetime.datetime.now().timestamp()),user['mobile'])
        print(k['botcode'])
        j=SSTRIKE_mode(k)

        strategy_collection.insert_one(j.__dict__)
        return redirect(url_for('index'))

@app.route('/add_fut_ssalgo', methods=['POST'])
def add_fut_ssalgo():
    if 'username' not in session:
        return redirect(url_for('login'))
    if request.form:
        k=dict(request.form)
        print(k)
        k['user']=session['username']
        users = db['users']
        user = users.find_one({'username' : k['user']})
        k['botcode']='{}_{}_{}_{}'.format(k['botname'],str(user['_id']),int(datetime.datetime.now().timestamp()),user['mobile'])
        print(k['botcode'])
        j=SSALGO_fut_mode(k)

        strategy_collection.insert_one(j.__dict__)
        return redirect(url_for('index'))

@app.route('/add_ssauto', methods=['POST'])
def add_ssauto():
    if 'username' not in session:
        return redirect(url_for('login'))
    if request.form:
        k=dict(request.form)
        print(k)
        k['user']=session['username']
        users = db['users']
        user = users.find_one({'username' : k['user']})
        k['botcode']='{}_{}_{}_{}'.format(k['botname'],str(user['_id']),int(datetime.datetime.now().timestamp()),user['mobile'])
        print(k['botcode'])
        j=SSAUTO_mode(k)

        strategy_collection.insert_one(j.__dict__)
        return redirect(url_for('index'))


@app.route('/add_fut_ssauto', methods=['POST'])
def add_fut_ssauto():
    if 'username' not in session:
        return redirect(url_for('login'))
    if request.form:
        k=dict(request.form)
        print(k)
        k['user']=session['username']
        users = db['users']
        user = users.find_one({'username' : k['user']})
        k['botcode']='{}_{}_{}_{}'.format(k['botname'],str(user['_id']),int(datetime.datetime.now().timestamp()),user['mobile'])
        print(k['botcode'])
        j=SSAUTO_fut_mode(k)

        strategy_collection.insert_one(j.__dict__)
        return redirect(url_for('index'))











@app.route('/add_ema', methods=['POST'])
def add_ema():
    if 'username' not in session:
        return redirect(url_for('login'))
    if request.form:
        k=dict(request.form)
        print(k)
        k['user']=session['username']
        users = db['users']
        user = users.find_one({'username' : k['user']})
        k['botcode']='{}_{}_{}_{}'.format(k['botname'],str(user['_id']),int(datetime.datetime.now().timestamp()),user['mobile'])
        print(k['botcode'])
        j=EMA_mode(k)

        strategy_collection.insert_one(j.__dict__)
        return redirect(url_for('index'))

@app.route('/add_pema', methods=['POST'])
def add_pema():
    if 'username' not in session:
        return redirect(url_for('login'))
    if request.form:
        k=dict(request.form)
        print(k)
        k['user']=session['username']
        users = db['users']
        user = users.find_one({'username' : k['user']})
        k['botcode']='{}_{}_{}_{}'.format(k['botname'],str(user['_id']),int(datetime.datetime.now().timestamp()),user['mobile'])
        print(k['botcode'])
        j=PEMA_mode(k)

        strategy_collection.insert_one(j.__dict__)
        return redirect(url_for('index'))


@app.route('/add_fut_pema', methods=['POST'])
def add_fut_pema():
    if 'username' not in session:
        return redirect(url_for('login'))
    if request.form:
        k=dict(request.form)
        print(k)
        k['user']=session['username']
        users = db['users']
        user = users.find_one({'username' : k['user']})
        k['botcode']='{}_{}_{}_{}'.format(k['botname'],str(user['_id']),int(datetime.datetime.now().timestamp()),user['mobile'])
        print(k['botcode'])
        j=PEMA_fut_mode(k)

        strategy_collection.insert_one(j.__dict__)
        return redirect(url_for('index'))

@app.route('/add_fut_ema', methods=['POST'])
def add_fut_ema():
    if 'username' not in session:
        return redirect(url_for('login'))
    if request.form:
        k=dict(request.form)
        print(k)
        k['user']=session['username']
        users = db['users']
        user = users.find_one({'username' : k['user']})
        k['botcode']='{}_{}_{}_{}'.format(k['botname'],str(user['_id']),int(datetime.datetime.now().timestamp()),user['mobile'])
        print(k['botcode'])
        j=EMA_fut_mode(k)

        strategy_collection.insert_one(j.__dict__)
        return redirect(url_for('index'))



@app.route('/add_order', methods=['POST'])
def add_order():
    if 'username' not in session:
        return redirect(url_for('login'))
    if request.form:
        k = (dict(request.form))
        k['exittime']=int(datetime.datetime.now().timestamp())
        k['user']=session['username']
        j = WebOrder(k)
        orders_collection.insert_one(j.__dict__)
        j = j.__dict__
        #trader.fakeorders[j['time']]=j
        #trader.breakoutstrats[j['time']] = HuntLevel(trader, j['trigger_price'], j['trigger_type'], j['symbol'], j['comparator_type'],
        #                                    j['option_type'], j['strike'], j['lot'], j['trail'], j['trail_stoploss'], j['tp_1'], j['tp_2'], j['sl'], j['strike'], j['time']) 
    return redirect(url_for('index'))


@app.route('/add_new_order', methods=['POST'])
def add_new_order():
    if 'username' not in session:
        return redirect(url_for('login'))
    print('newww')
    print(dict(request.form))
    print('newww')
    if request.form:
        k = (dict(request.form))
        k['exittime']=int(datetime.datetime.now().timestamp())
        k['user']=session['username']
        users = db['users']
        user = users.find_one({'username' : k['user']})
        print(user)
        k['botcode']='{}_{}_{}_{}'.format(k['botname'],str(user['_id']),int(datetime.datetime.now().timestamp()),user['mobile'])
        print(k['botcode'])
        
        j = EORDER_mode(k)
        print(j)
        #orders_collection.insert_one(j.__dict__)
        strategy_collection.insert_one(j.__dict__)
        j = j.__dict__
        
        #trader.fakeorders[j['time']]=j
        #trader.breakoutstrats[j['time']] = HuntLevel(trader, j['trigger_price'], j['trigger_type'], j['symbol'], j['comparator_type'],                                             j['option_type'], j['strike'], j['lot'], j['trail'], j['trail_stoploss'], j['tp_1'], j['tp_2'], j['sl'], j['strike'], j['time']) 
    return redirect(url_for('index'))
@app.route('/add_fractal_order', methods=['POST'])
def add_fractal_order():
    if 'username' not in session:
        return redirect(url_for('login'))
    print('newww')
    print(dict(request.form))
    print('newww')
    if request.form:
        k = (dict(request.form))
        k['exittime']=int(datetime.datetime.now().timestamp())
        k['user']=session['username']
        users = db['users']
        user = users.find_one({'username' : k['user']})
        print(user)
        k['botcode']='{}_{}_{}_{}'.format(k['botname'],str(user['_id']),int(datetime.datetime.now().timestamp()),user['mobile'])
        print(k['botcode'])
        
        j = FRACTALORDER_mode(k)
        print(j)
        #orders_collection.insert_one(j.__dict__)
        strategy_collection.insert_one(j.__dict__)
        j = j.__dict__
        
        #trader.fakeorders[j['time']]=j
        #trader.breakoutstrats[j['time']] = HuntLevel(trader, j['trigger_price'], j['trigger_type'], j['symbol'], j['comparator_type'],                                             j['option_type'], j['strike'], j['lot'], j['trail'], j['trail_stoploss'], j['tp_1'], j['tp_2'], j['sl'], j['strike'], j['time']) 
    return redirect(url_for('index'))

@app.route('/add_fractalnubia_order', methods=['POST'])
def add_fractalnubia_order():
    if 'username' not in session:
        return redirect(url_for('login'))
    print('newww')
    print(dict(request.form))
    print('newww')
    if request.form:
        k = (dict(request.form))
        k['exittime']=int(datetime.datetime.now().timestamp())
        k['user']=session['username']
        users = db['users']
        user = users.find_one({'username' : k['user']})
        print(user)
        k['botcode']='{}_{}_{}_{}'.format(k['botname'],str(user['_id']),int(datetime.datetime.now().timestamp()),user['mobile'])
        print(k['botcode'])
        
        j = FRACTALNUBIAORDER_mode(k)
        print(j)
        #orders_collection.insert_one(j.__dict__)
        strategy_collection.insert_one(j.__dict__)
        j = j.__dict__
        print(j)
        #trader.fakeorders[j['time']]=j
        #trader.breakoutstrats[j['time']] = HuntLevel(trader, j['trigger_price'], j['trigger_type'], j['symbol'], j['comparator_type'],                                             j['option_type'], j['strike'], j['lot'], j['trail'], j['trail_stoploss'], j['tp_1'], j['tp_2'], j['sl'], j['strike'], j['time']) 
    return redirect(url_for('index'))

@app.route('/add_fractalnubiatime_order', methods=['POST'])
def add_fractalnubiatime_order():
    if 'username' not in session:
        return redirect(url_for('login'))
    print('newww')
    print(dict(request.form))
    print('newww')
    if request.form:
        k = (dict(request.form))
        k['exittime']=int(datetime.datetime.now().timestamp())
        k['user']=session['username']
        users = db['users']
        user = users.find_one({'username' : k['user']})
        print(user)
        k['botcode']='{}_{}_{}_{}'.format(k['botname'],str(user['_id']),int(datetime.datetime.now().timestamp()),user['mobile'])
        print(k['botcode'])
        
        j = FRACTALNUBIATIMEORDER_mode(k)
        print(j)
        #orders_collection.insert_one(j.__dict__)
        strategy_collection.insert_one(j.__dict__)
        j = j.__dict__
        print(j)
        #trader.fakeorders[j['time']]=j
        #trader.breakoutstrats[j['time']] = HuntLevel(trader, j['trigger_price'], j['trigger_type'], j['symbol'], j['comparator_type'],                                             j['option_type'], j['strike'], j['lot'], j['trail'], j['trail_stoploss'], j['tp_1'], j['tp_2'], j['sl'], j['strike'], j['time']) 
    return redirect(url_for('index'))


@app.route('/add_wma_order', methods=['POST'])
def add_wma_order():
    if 'username' not in session:
        return redirect(url_for('login'))
    print('newww')
    print(dict(request.form))
    print('newww')
    if request.form:
        k = (dict(request.form))
        k['exittime']=int(datetime.datetime.now().timestamp())
        k['user']=session['username']
        users = db['users']
        user = users.find_one({'username' : k['user']})
        print(user)
        k['botcode']='{}_{}_{}_{}'.format(k['botname'],str(user['_id']),int(datetime.datetime.now().timestamp()),user['mobile'])
        print(k['botcode'])
        
        j = WMA_ORDER_mode(k)
        print(j)
        #orders_collection.insert_one(j.__dict__)
        strategy_collection.insert_one(j.__dict__)
        j = j.__dict__
        print(j)
        #trader.fakeorders[j['time']]=j
        #trader.breakoutstrats[j['time']] = HuntLevel(trader, j['trigger_price'], j['trigger_type'], j['symbol'], j['comparator_type'],                                             j['option_type'], j['strike'], j['lot'], j['trail'], j['trail_stoploss'], j['tp_1'], j['tp_2'], j['sl'], j['strike'], j['time']) 
    return redirect(url_for('index'))



@app.route('/add_fractalnubiatimehedge_order', methods=['POST'])
def add_fractalnubiatimehedge_order():
    if 'username' not in session:
        return redirect(url_for('login'))
    print('newww')
    print(dict(request.form))
    print('newww')

    if request.form:
        options = request.form.getlist('ooption')
        strikes = request.form.getlist('ostrike')
        sides = request.form.getlist('oside')
        expiries = request.form.getlist('oexpiry')
        lots = request.form.getlist('olot')

        # Combine data into a list of dictionaries
        data = [
            {'option': option, 'strike': strike, 'side': side, 'expiry': expiry,'lot':lot}
            for option, strike, side, expiry,lot in zip(options, strikes, sides, expiries,lots)
        ]

        # Debugging: Print the data
        print(data)

        k = (dict(request.form))
        k['exittime']=int(datetime.datetime.now().timestamp())
        k['user']=session['username']
        users = db['users']
        k['legs']=data
        user = users.find_one({'username' : k['user']})
        print(user)
        k['botcode']='{}_{}_{}_{}'.format(k['botname'],str(user['_id']),int(datetime.datetime.now().timestamp()),user['mobile'])
        print(k['botcode'])
        
        j = FRACTALNUBIATIMEHEDGEORDER_mode(k)
        print(j)
        #orders_collection.insert_one(j.__dict__)
        strategy_collection.insert_one(j.__dict__)
        j = j.__dict__
        print(j)
        #trader.fakeorders[j['time']]=j
        #trader.breakoutstrats[j['time']] = HuntLevel(trader, j['trigger_price'], j['trigger_type'], j['symbol'], j['comparator_type'],                                             j['option_type'], j['strike'], j['lot'], j['trail'], j['trail_stoploss'], j['tp_1'], j['tp_2'], j['sl'], j['strike'], j['time']) 
    return redirect(url_for('index'))


@app.route('/add_fractalnubiatimehedgeoption_order', methods=['POST'])
def add_fractalnubiatimehedgeoption_order():
    if 'username' not in session:
        return redirect(url_for('login'))
    print('newww')
    print(dict(request.form))
    print('newww')

    if request.form:
        options = request.form.getlist('ooption')
        strikes = request.form.getlist('ostrike')
        sides = request.form.getlist('oside')
        expiries = request.form.getlist('oexpiry')
        lots = request.form.getlist('olot')

        # Combine data into a list of dictionaries
        data = [
            {'option': option, 'strike': strike, 'side': side, 'expiry': expiry,'lot':lot}
            for option, strike, side, expiry,lot in zip(options, strikes, sides, expiries,lots)
        ]

        # Debugging: Print the data
        print(data)

        k = (dict(request.form))
        k['exittime']=int(datetime.datetime.now().timestamp())
        k['user']=session['username']
        users = db['users']
        k['legs']=data
        user = users.find_one({'username' : k['user']})
        print(user)
        k['botcode']='{}_{}_{}_{}'.format(k['botname'],str(user['_id']),int(datetime.datetime.now().timestamp()),user['mobile'])
        print(k['botcode'])
        
        j = FRACTALNUBIATIMEHEDGEOPTIONORDER_mode(k)
        print(j)
        #orders_collection.insert_one(j.__dict__)
        strategy_collection.insert_one(j.__dict__)
        j = j.__dict__
        print(j)
        #trader.fakeorders[j['time']]=j
        #trader.breakoutstrats[j['time']] = HuntLevel(trader, j['trigger_price'], j['trigger_type'], j['symbol'], j['comparator_type'],                                             j['option_type'], j['strike'], j['lot'], j['trail'], j['trail_stoploss'], j['tp_1'], j['tp_2'], j['sl'], j['strike'], j['time']) 
    return redirect(url_for('index'))


@app.route('/add_fractalhedge_order', methods=['POST'])
def add_fractalhedge_order():
    if 'username' not in session:
        return redirect(url_for('login'))
    print('newww')
    print(dict(request.form))
    print('newww')
    if request.form:
        k = (dict(request.form))
        k['exittime']=int(datetime.datetime.now().timestamp())
        k['user']=session['username']
        users = db['users']
        user = users.find_one({'username' : k['user']})
        print(user)
        k['botcode']='{}_{}_{}_{}'.format(k['botname'],str(user['_id']),int(datetime.datetime.now().timestamp()),user['mobile'])
        print(k['botcode'])
        
        j = FRACTALHEDGEORDER_mode(k)
        print(j)
        #orders_collection.insert_one(j.__dict__)
        strategy_collection.insert_one(j.__dict__)
        j = j.__dict__
        
        #trader.fakeorders[j['time']]=j
        #trader.breakoutstrats[j['time']] = HuntLevel(trader, j['trigger_price'], j['trigger_type'], j['symbol'], j['comparator_type'],                                             j['option_type'], j['strike'], j['lot'], j['trail'], j['trail_stoploss'], j['tp_1'], j['tp_2'], j['sl'], j['strike'], j['time']) 
    return redirect(url_for('index'))



@app.route('/edit_rf/<string:order_time>', methods=['POST'])
def edit_rf(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    k = (dict(request.form))
    k['user']=session['username']
    k['exittime']=int(datetime.datetime.now().timestamp())
    print(k)
    j = RF_mode(k)
    print(j.__dict__)
    strategy_collection.update_one({'botcode': order_time,'user':session['username']}, {'$set': j.__dict__})
    return redirect(url_for('index'))
@app.route('/edit_admin_ssalgo/<string:order_time>', methods=['POST'])
def edit_admin_ssalgo(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    userdata = users_collection.find_one({'username': session['username']})
    if 'admin' in list(userdata.keys()):
        adminuser=userdata['admin']
    else:
        return redirect(url_for('index'))
    k = (dict(request.form))
    gta=strategy_collection.find_one({'botcode': order_time})
    k['user']=gta['user']
    k['exittime']=int(datetime.datetime.now().timestamp())
    if 'onspot' in list(k.keys()):
        j = SSALGO_fut_mode(k)
    else:
        j = SSALGO_mode(k)
    strategy_collection.update_one({'botcode': order_time}, {'$set': j.__dict__})
    
    return redirect(url_for('get_strategy'))

@app.route('/edit_admin_ssauto/<string:order_time>', methods=['POST'])
def edit_admin_ssauto(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    userdata = users_collection.find_one({'username': session['username']})
    if 'admin' in list(userdata.keys()):
        adminuser=userdata['admin']
    else:
        return redirect(url_for('index'))
    k = (dict(request.form))
    print(k)
    #k['user']=session['username']
    gta=strategy_collection.find_one({'botcode': order_time})
    k['user']=gta['user']
    k['exittime']=int(datetime.datetime.now().timestamp())
    if 'onspot' in list(k.keys()):
        j = SSAUTO_fut_mode(k)
    else:
        j = SSAUTO_mode(k)
    strategy_collection.update_one({'botcode': order_time}, {'$set': j.__dict__})
    
    return redirect(url_for('get_strategy'))



@app.route('/edit_admin_ema/<string:order_time>', methods=['POST'])
def edit_admin_ema(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    userdata = users_collection.find_one({'username': session['username']})
    if 'admin' in list(userdata.keys()):
        adminuser=userdata['admin']
    else:
        return redirect(url_for('index'))
    k = (dict(request.form))
    gta=strategy_collection.find_one({'botcode': order_time})
    k['user']=gta['user']
    k['exittime']=int(datetime.datetime.now().timestamp())
    if 'onspot' in list(k.keys()):
        j = EMA_fut_mode(k)
    else:
        j = EMA_mode(k)
    strategy_collection.update_one({'botcode': order_time}, {'$set': j.__dict__})
    
    return redirect(url_for('get_strategy'))



@app.route('/edit_admin_pema/<string:order_time>', methods=['POST'])
def edit_admin_pema(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    userdata = users_collection.find_one({'username': session['username']})
    if 'admin' in list(userdata.keys()):
        adminuser=userdata['admin']
    else:
        return redirect(url_for('index'))
    k = (dict(request.form))
    gta=strategy_collection.find_one({'botcode': order_time})
    k['user']=gta['user']
    k['exittime']=int(datetime.datetime.now().timestamp())
    if 'onspot' in list(k.keys()):
        j = PEMA_fut_mode(k)
    else:
        j = PEMA_mode(k)
    strategy_collection.update_one({'botcode': order_time}, {'$set': j.__dict__})
    
    return redirect(url_for('get_strategy'))

@app.route('/edit_admin_sstrike/<string:order_time>', methods=['POST'])
def edit_admin_sstrike(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    userdata = users_collection.find_one({'username': session['username']})
    if 'admin' in list(userdata.keys()):
        adminuser=userdata['admin']
    else:
        return redirect(url_for('index'))
    k = (dict(request.form))
    gta=strategy_collection.find_one({'botcode': order_time})
    k['user']=gta['user']
    k['exittime']=int(datetime.datetime.now().timestamp())    
    j = SSTRIKE_mode(k)
    strategy_collection.update_one({'botcode': order_time}, {'$set': j.__dict__})
    
    return redirect(url_for('get_strategy'))


@app.route('/edit_admin_ssequityfno/<string:order_time>', methods=['POST'])
def edit_admin_ssequityfno(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    userdata = users_collection.find_one({'username': session['username']})
    if 'admin' in list(userdata.keys()):
        adminuser=userdata['admin']
    else:
        return redirect(url_for('index'))
    k = (dict(request.form))
    print(k)
    gta=strategy_collection.find_one({'botcode': order_time})
    k['user']=gta['user']
    k['exittime']=int(datetime.datetime.now().timestamp())
    j=SSEQUITYFNO_EQ_mode(k)

    strategy_collection.update_one({'botcode': order_time}, {'$set': j.__dict__})
    
    return redirect(url_for('get_strategy'))



@app.route('/edit_admin_ssequity/<string:order_time>', methods=['POST'])
def edit_admin_ssequity(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    userdata = users_collection.find_one({'username': session['username']})
    if 'admin' in list(userdata.keys()):
        adminuser=userdata['admin']
    else:
        return redirect(url_for('index'))
    k = (dict(request.form))
    print(k)
    gta=strategy_collection.find_one({'botcode': order_time})
    k['user']=gta['user']
    k['exittime']=int(datetime.datetime.now().timestamp())
    j=SSEQUITY_EQ_mode(k)

    strategy_collection.update_one({'botcode': order_time}, {'$set': j.__dict__})
    
    return redirect(url_for('get_strategy'))














@app.route('/edit_ssalgo/<string:order_time>', methods=['POST'])
def edit_ssalgo(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    k = (dict(request.form))
    k['user']=session['username']
    k['exittime']=int(datetime.datetime.now().timestamp())
    if 'onspot' in list(k.keys()):
        j = SSALGO_fut_mode(k)
    else:
        j = SSALGO_mode(k)
    strategy_collection.update_one({'botcode': order_time,'user':session['username']}, {'$set': j.__dict__})
    
    return redirect(url_for('index'))

@app.route('/edit_ssauto/<string:order_time>', methods=['POST'])
def edit_ssauto(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    k = (dict(request.form))
    print(k)
    k['user']=session['username']
    k['exittime']=int(datetime.datetime.now().timestamp())
    if 'onspot' in list(k.keys()):
        j = SSAUTO_fut_mode(k)
    else:
        j = SSAUTO_mode(k)
    strategy_collection.update_one({'botcode': order_time,'user':session['username']}, {'$set': j.__dict__})
    
    return redirect(url_for('index'))

@app.route('/edit_ssequity/<string:order_time>', methods=['POST'])
def edit_ssequity(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    k = (dict(request.form))
    print(k)
    k['user']=session['username']
    k['exittime']=int(datetime.datetime.now().timestamp())
    j=SSEQUITY_EQ_mode(k)

    strategy_collection.update_one({'botcode': order_time,'user':session['username']}, {'$set': j.__dict__})
    
    return redirect(url_for('index'))

@app.route('/edit_ssequityfno/<string:order_time>', methods=['POST'])
def edit_ssequityfno(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    k = (dict(request.form))
    print(k)
    k['user']=session['username']
    k['exittime']=int(datetime.datetime.now().timestamp())
    j=SSEQUITYFNO_EQ_mode(k)

    strategy_collection.update_one({'botcode': order_time,'user':session['username']}, {'$set': j.__dict__})
    
    return redirect(url_for('index'))
@app.route('/edit_sstrike/<string:order_time>', methods=['POST'])
def edit_sstrike(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    k = (dict(request.form))
    k['user']=session['username']
    k['exittime']=int(datetime.datetime.now().timestamp())
    j = SSTRIKE_mode(k)
    strategy_collection.update_one({'botcode': order_time,'user':session['username']}, {'$set': j.__dict__})
    
    return redirect(url_for('index'))

@app.route('/edit_ema/<string:order_time>', methods=['POST'])
def edit_ema(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    k = (dict(request.form))
    k['user']=session['username']
    k['exittime']=int(datetime.datetime.now().timestamp())
    if 'onspot' in list(k.keys()):
        j = EMA_fut_mode(k)
    else:
        j = EMA_mode(k)
    strategy_collection.update_one({'botcode': order_time,'user':session['username']}, {'$set': j.__dict__})
    return redirect(url_for('index'))


@app.route('/edit_pema/<string:order_time>', methods=['POST'])
def edit_pema(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    k = (dict(request.form))
    k['user']=session['username']
    k['exittime']=int(datetime.datetime.now().timestamp())
    if 'onspot' in list(k.keys()):
        j = PEMA_fut_mode(k)
    else:
        j = PEMA_mode(k)
    strategy_collection.update_one({'botcode': order_time,'user':session['username']}, {'$set': j.__dict__})
    return redirect(url_for('index'))



@app.route('/edit_strategyinput/<string:order_time>', methods=['POST'])
def edit_strategyinput(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    k = (dict(request.form))
    
    strategyinput_collection.update_one({'strategy': order_time}, {'$set': {'strategy':k['strategy']
        ,'r1':float(k['r1']),'k1':float(k['k1']),'r2':float(k['r2']),'k2':float(k['k2']),'timeframe':k['timeframe'] }})
    trader.strategyinputs[order_time]=strategyinput_collection.find_one({'strategy':order_time})
    
    return redirect(url_for('admin'))


@app.route('/edit_order/<string:order_time>', methods=['POST'])
def edit_order(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    k = (dict(request.form))
    k['user']=session['username']
    k['exittime']=int(datetime.datetime.now().timestamp())
    j = WebOrder(k)
    orders_collection.update_one({'time': order_time,'user':session['username']}, {'$set': j.__dict__})
    j = j.__dict__
    trader.fakeorders[j['time']]=j
    return redirect(url_for('index'))

@app.route('/edit_eorder/<string:order_time>', methods=['POST'])
def edit_eorder(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    k = (dict(request.form))
    #print('###############supreeem###########')
    k['user']=session['username']
    #print(k)
    k['exittime']=int(datetime.datetime.now().timestamp())
    j = EORDER_mode(k)
    #print('##############ultimatem###############')
    #print(j.__dict__)
    strategy_collection.update_one({'botcode': order_time,'user':session['username']}, {'$set': j.__dict__})
    j = j.__dict__
    #trader.fakeorders[j['time']]=j
    return redirect(url_for('index'))
@app.route('/edit_fractalorder/<string:order_time>', methods=['POST'])
def edit_fractalorder(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    k = (dict(request.form))
    #print('###############supreeem###########')
    k['user']=session['username']
    #print(k)
    k['exittime']=int(datetime.datetime.now().timestamp())
    j = FRACTALORDER_mode(k)
    #print('##############ultimatem###############')
    #print(j.__dict__)
    strategy_collection.update_one({'botcode': order_time,'user':session['username']}, {'$set': j.__dict__})
    j = j.__dict__
    #trader.fakeorders[j['time']]=j
    return redirect(url_for('index'))

@app.route('/edit_fractalnubiaorder/<string:order_time>', methods=['POST'])
def edit_fractalnubiaorder(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    k = (dict(request.form))
    #print('###############supreeem###########')
    k['user']=session['username']
    #print(k)
    k['exittime']=int(datetime.datetime.now().timestamp())
    j = FRACTALNUBIAORDER_mode(k)
    #print('##############ultimatem###############')
    #print(j.__dict__)
    strategy_collection.update_one({'botcode': order_time,'user':session['username']}, {'$set': j.__dict__})
    j = j.__dict__
    #trader.fakeorders[j['time']]=j
    return redirect(url_for('index'))


@app.route('/edit_wmaorder/<string:order_time>', methods=['POST'])
def edit_wmaorder(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    k = (dict(request.form))
    #print('###############supreeem###########')
    k['user']=session['username']
    #print(k)
    k['exittime']=int(datetime.datetime.now().timestamp())
    j = WMA_ORDER_mode(k)
    #print('##############ultimatem###############')
    #print(j.__dict__)
    strategy_collection.update_one({'botcode': order_time,'user':session['username']}, {'$set': j.__dict__})
    j = j.__dict__
    #trader.fakeorders[j['time']]=j
    return redirect(url_for('index'))


@app.route('/edit_fractalnubiatimeorder/<string:order_time>', methods=['POST'])
def edit_fractalnubiatimeorder(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    k = (dict(request.form))
    #print('###############supreeem###########')
    k['user']=session['username']
    #print(k)
    k['exittime']=int(datetime.datetime.now().timestamp())
    print(k)
    j = FRACTALNUBIATIMEORDER_mode(k)
    #print('##############ultimatem###############')
    #print(j.__dict__)
    strategy_collection.update_one({'botcode': order_time,'user':session['username']}, {'$set': j.__dict__})
    j = j.__dict__
    #trader.fakeorders[j['time']]=j
    return redirect(url_for('index'))

@app.route('/edit_fractalnubiatimehedgeorder/<string:order_time>', methods=['POST'])
def edit_fractalnubiatimehedgeorder(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    options = request.form.getlist('ooption')
    strikes = request.form.getlist('ostrike')
    sides = request.form.getlist('oside')
    expiries = request.form.getlist('oexpiry')
    lots = request.form.getlist('olot')

    # Combine data into a list of dictionaries
    data = [
        {'option': option, 'strike': strike, 'side': side, 'expiry': expiry,'lot':lot}
        for option, strike, side, expiry,lot in zip(options, strikes, sides, expiries,lots)
    ]

    # Debugging: Print the data
    print(data)
    k = (dict(request.form))
    #print('###############supreeem###########')
    k['user']=session['username']
    #print(k)
    k['legs']=data
    k['exittime']=int(datetime.datetime.now().timestamp())
    print(k)
    j = FRACTALNUBIATIMEHEDGEORDER_mode(k)
    #print('##############ultimatem###############')
    #print(j.__dict__)
    strategy_collection.update_one({'botcode': order_time,'user':session['username']}, {'$set': j.__dict__})
    j = j.__dict__
    #trader.fakeorders[j['time']]=j
    return redirect(url_for('index'))


@app.route('/edit_fractalnubiatimehedgeoptionorder/<string:order_time>', methods=['POST'])
def edit_fractalnubiatimehedgeoptionorder(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    options = request.form.getlist('ooption')
    strikes = request.form.getlist('ostrike')
    sides = request.form.getlist('oside')
    expiries = request.form.getlist('oexpiry')
    lots = request.form.getlist('olot')

    # Combine data into a list of dictionaries
    data = [
        {'option': option, 'strike': strike, 'side': side, 'expiry': expiry,'lot':lot}
        for option, strike, side, expiry,lot in zip(options, strikes, sides, expiries,lots)
    ]

    # Debugging: Print the data
    print(data)
    k = (dict(request.form))
    #print('###############supreeem###########')
    k['user']=session['username']
    #print(k)
    k['legs']=data
    k['exittime']=int(datetime.datetime.now().timestamp())
    print(k)
    j = FRACTALNUBIATIMEHEDGEOPTIONORDER_mode(k)
    #print('##############ultimatem###############')
    #print(j.__dict__)
    strategy_collection.update_one({'botcode': order_time,'user':session['username']}, {'$set': j.__dict__})
    j = j.__dict__
    #trader.fakeorders[j['time']]=j
    return redirect(url_for('index'))

@app.route('/edit_fractalhedgeorder/<string:order_time>', methods=['POST'])
def edit_fractalhedgeorder(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    k = (dict(request.form))
    #print('###############supreeem###########')
    k['user']=session['username']
    #print(k)
    k['exittime']=int(datetime.datetime.now().timestamp())
    j = FRACTALHEDGEORDER_mode(k)
    #print('##############ultimatem###############')
    #print(j.__dict__)
    strategy_collection.update_one({'botcode': order_time,'user':session['username']}, {'$set': j.__dict__})
    j = j.__dict__
    #trader.fakeorders[j['time']]=j
    return redirect(url_for('index'))

@app.route('/stop_ssalgo/<string:order_time>')
def stop_ssalgo(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    strategy_collection.update_one({'botcode': order_time,'user':session['username']}, {'$set': {'status':'paused'}})
    return redirect(url_for('index'))

@app.route('/start_ssalgo/<string:order_time>')
def start_ssalgo(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))

    strategy_collection.update_one({'botcode': order_time,'user':session['username']}, {'$set': {'status':'opened'}})
    return redirect(url_for('index'))

@app.route('/stop_admin_ssalgo/<string:order_time>')
def stop_admin_ssalgo(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    userdata = users_collection.find_one({'username': session['username']})
    if 'admin' in list(userdata.keys()):
        adminuser=userdata['admin']
    else:
        return redirect(url_for('index'))
    strategy_collection.update_one({'botcode': order_time}, {'$set': {'status':'paused'}})
    return redirect(url_for('get_strategy'))

@app.route('/start_admin_ssalgo/<string:order_time>')
def start_admin_ssalgo(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    strategy_collection.update_one({'botcode': order_time}, {'$set': {'status':'opened'}})
    return redirect(url_for('get_strategy'))

@app.route('/start_control/<string:order_time>')
def start_control(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    userdata = users_collection.find_one({'username': session['username']})
    if 'admin' in list(userdata.keys()):
        adminuser=userdata['admin']
    else:
        return redirect(url_for('index'))
    admincontrol_collection.update_one({'symbol': order_time}, {'$set': {'controlmode':True}})
    trader.controls[order_time]=admincontrol_collection.find_one({'symbol':order_time})
    #print(trader.controls)
    return redirect(url_for('admin'))
@app.route('/stop_control/<string:order_time>')
def stop_control(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    userdata = users_collection.find_one({'username': session['username']})
    if 'admin' in list(userdata.keys()):
        adminuser=userdata['admin']
    else:
        return redirect(url_for('index'))
    admincontrol_collection.update_one({'symbol': order_time}, {'$set': {'controlmode':False}})
    trader.controls[order_time]=admincontrol_collection.find_one({'symbol':order_time})
    #print(trader.controls)
    return redirect(url_for('admin'))
@app.route('/start_cebuy/<string:order_time>')
def start_cebuy(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    userdata = users_collection.find_one({'username': session['username']})
    if 'admin' in list(userdata.keys()):
        adminuser=userdata['admin']
    else:
        return redirect(url_for('index'))
    admincontrol_collection.update_one({'symbol': order_time}, {'$set': {'Buytrade':True}})
    trader.controls[order_time]=admincontrol_collection.find_one({'symbol':order_time})
    #print(trader.controls)
    return redirect(url_for('admin'))
@app.route('/start_cesell/<string:order_time>')
def start_cesell(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    userdata = users_collection.find_one({'username': session['username']})
    if 'admin' in list(userdata.keys()):
        adminuser=userdata['admin']
    else:
        return redirect(url_for('index'))
    admincontrol_collection.update_one({'symbol': order_time}, {'$set': {'Buytrade':False}})
    trader.controls[order_time]=admincontrol_collection.find_one({'symbol':order_time})
    #print(trader.controls)
    return redirect(url_for('admin'))
@app.route('/start_pebuy/<string:order_time>')
def start_pebuy(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    userdata = users_collection.find_one({'username': session['username']})
    if 'admin' in list(userdata.keys()):
        adminuser=userdata['admin']
    else:
        return redirect(url_for('index'))
    admincontrol_collection.update_one({'symbol': order_time}, {'$set': {'Selltrade':True}})
    trader.controls[order_time]=admincontrol_collection.find_one({'symbol':order_time})
    #print(trader.controls)
    return redirect(url_for('admin'))
@app.route('/start_pesell/<string:order_time>')
def start_pesell(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    userdata = users_collection.find_one({'username': session['username']})
    if 'admin' in list(userdata.keys()):
        adminuser=userdata['admin']
    else:
        return redirect(url_for('index'))
    admincontrol_collection.update_one({'symbol': order_time}, {'$set': {'Selltrade':False}})
    trader.controls[order_time]=admincontrol_collection.find_one({'symbol':order_time})
    #print(trader.controls)
    return redirect(url_for('admin'))




@app.route('/start_strategyco/<string:order_time>')
def start_strategyco(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    userdata = users_collection.find_one({'username': session['username']})
    if 'admin' in list(userdata.keys()):
        adminuser=userdata['admin']
    else:
        return redirect(url_for('index'))
    #admincontrol_collection.update_one({'symbol': order_time}, {'$set': {'Selltrade':True}})
    strategyinput_collection.update_one({'strategy': order_time}, {'$set': {'update':True}})
    #trader.controls[order_time]=admincontrol_collection.find_one({'symbol':order_time})
    trader.strategyinputs[order_time]=strategyinput_collection.find_one({'strategy':order_time})
    #print(trader.controls)
    return redirect(url_for('admin'))
@app.route('/stop_strategyco/<string:order_time>')
def stop_strategyco(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    userdata = users_collection.find_one({'username': session['username']})
    if 'admin' in list(userdata.keys()):
        adminuser=userdata['admin']
    else:
        return redirect(url_for('index'))
    #admincontrol_collection.update_one({'symbol': order_time}, {'$set': {'Selltrade':False}})
    strategyinput_collection.update_one({'strategy': order_time}, {'$set': {'update':False}})
    trader.strategyinputs[order_time]=strategyinput_collection.find_one({'strategy':order_time})
    #print(trader.controls)
    return redirect(url_for('admin'))







@app.route('/delete_ssalgo/<string:order_time>')
def delete_ssalgo(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    #strategy_collection.delete_one({'time': order_time,'user':session['username']})
    strategy_collection.update_one({'botcode': order_time,'user':session['username']}, {'$set': {'status':'closed'}})
    return redirect(url_for('index'))

@app.route('/delete_admin_ssalgo/<string:order_time>')
def delete_admin_ssalgo(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    userdata = users_collection.find_one({'username': session['username']})
    if 'admin' in list(userdata.keys()):
        adminuser=userdata['admin']
    else:
        return redirect(url_for('index'))
    #strategy_collection.delete_one({'time': order_time,'user':session['username']})
    strategy_collection.update_one({'botcode': order_time}, {'$set': {'status':'closed'}})
    return redirect(url_for('get_strategy'))

@app.route('/delete_order/<string:order_time>')
def delete_order(order_time):
    if 'username' not in session:
        return redirect(url_for('login'))
    orders_collection.delete_one({'time': order_time,'user':session['username']})
    return redirect(url_for('index'))



@app.route('/add_apikey_form')
def add_apikey_form():
    if 'username' not in session:
        return redirect(url_for('login'))
    return render_template('add_edit_apikey.html', action_url=url_for('add_apikey'))

@app.route('/edit_apikey_form',methods=['POST','GET'])
def edit_apikey_form():
    if 'username' not in session:
        return redirect(url_for('login'))

    z=list(broker_collection.find({'user':session['username']}))
    selected_broker='aliceblue'
    if z:

        selected_broker=z[0]['selectedbroker']
    apikey = apikeys_collection.find_one({'user': session['username'],'broker':'aliceblue'})
    apii={}
    apikey1 = apikeys_collection.find_one({'user': session['username'],'broker':'shoonya'})
    apii=apikey1
    if not apikey1:
        apii={}
        apii['usr']    = ''
        apii['pwd']         = ''
        apii['factor2']     = ''
        apii['vc']          = ''
        apii['app_key']     = ''
        apii['imei']        = ''
        apii['broker']='shoonya'
        
    return render_template('add_edit_apikey.html',selected_broker=selected_broker , order=apikey,shoonya=apii, action_url=url_for('edit_apikey'),action_url1=url_for('edit_broker'))

@app.route('/edit_broker',methods=['POST'])
def edit_broker():
    if 'username' not in session:
        return redirect(url_for('login'))
    if request.form:
        k = (dict(request.form))
        k['user']=session['username']
        j={}
        for i in k:
            j[i.replace(' ','')]=k[i].replace(' ','')
        if not broker_collection.find_one({'user': session['username']}):
            broker_collection.insert_one(j)
            trader.userloggedin = [item for item in trader.userloggedin if item != session['username']]
        else:
            broker_collection.update_one({'user': session['username']}, {'$set':j})
            trader.userloggedin = [item for item in trader.userloggedin if item != session['username']]
    return redirect(url_for('edit_apikey_form'))

@app.route('/add_apikey', methods=['POST'])
def add_apikey():
    if 'username' not in session:
        return redirect(url_for('login'))
    if request.form:
        k = (dict(request.form))
        k['user']=session['username']
        print(k)
        del k['_id']
        if not apikeys_collection.find_one({'user':session['username'],'broker':request.form['broker']}):
            apikeys_collection.insert_one(k)
    return redirect(url_for('index'))


@app.route('/edit_apikey', methods=['POST'])
def edit_apikey():
    if 'username' not in session:
        return redirect(url_for('login'))
    k = (dict(request.form))
    k['user']=session['username']
    del k['_id']
    #j = Webapikey(k)

    j={}
    for i in k:
        j[i.replace(' ','')]=k[i].replace(' ','')
    if not apikeys_collection.find_one({'user':session['username'],'broker':str(request.form['broker']).replace(' ','')}):
        apikeys_collection.insert_one(j)
    else:
        apikeys_collection.update_one({'user': session['username'],'broker':str(request.form['broker']).replace(' ','')}, {'$set':j})

    return redirect(url_for('index'))





@app.route("/dash")
def dash():
    return render_template('dark-theme-demo.html', utc_dt=datetime.datetime.utcnow())


def get_user_collection():
    return db["users"]

def generate_reset_token():
    return secrets.token_urlsafe(32)

def send_reset_email(email, reset_token):
    msg = Message('Password Reset Request', sender='your_email@example.com', recipients=[email])
    msg.body = f'''To reset your password, visit the following link:
{url_for('reset_password', reset_token=reset_token, _external=True)}

If you did not make this request, ignore this email.
'''
    mail.send(msg)

@app.route('/logout')
def logout():
    session.pop('username', None)
    return redirect(url_for('index'))

@app.route('/login', methods=['POST','GET'])
def login():
    global freeday
    if 'username' in session:
        return redirect(url_for('index'))
    if request.method == 'POST':
        users = db['users']
        #login_user = db['users'].find_one({'username' : request.form['username']})
        login_user = users.find_one({'$or': [{'username': str(request.form['username']).lower() }, {'email': str(request.form['username']).lower() }]})
        print(login_user)
        if login_user:
            if bcrypt.hashpw(request.form['password'].encode('utf-8'), login_user['password']) == login_user['password']:
                session['username'] = login_user['username']#request.form['username']
                subscribe_user = subscriptionperiod_collection.find_one({'user':login_user['username']})
                if not subscribe_user:
                    today_date = datetime.datetime.now().date()
                    future_date = today_date + datetime.timedelta(days=freeday)
                    ftoday=today_date.strftime('%Y-%m-%d')
                    ffuture=future_date.strftime('%Y-%m-%d')
                    ser={'user':login_user['username'],'start':ftoday,'end':ffuture,'subtype':"free"}
                    subscriptionperiod_collection.insert_one(ser)

                return redirect(url_for('index'))

    return render_template('login.html')

@app.route('/register', methods=['POST', 'GET'])
def register():
    if request.method == 'POST':
        users = db['users']
        existing_user = users.find_one({'$or': [{'username': str(request.form['username']).lower()}, {'email': str(request.form['email']).lower() }]})#users.find_one({'username' : request.form['username']})

        if existing_user is None:
            hashpass = bcrypt.hashpw(request.form['password'].encode('utf-8'), bcrypt.gensalt())
            users.insert_one({'username' : str(request.form['username']).lower(),'email' : str(request.form['email']).lower(),'mobile' : request.form['mobile'], 'password' : hashpass})
            session['username'] = str(request.form['username']).lower()
            subscribe_user = subscriptionperiod_collection.find_one({'user':session['username']})
            if not subscribe_user:
                today_date = datetime.datetime.now().date()
                future_date = today_date + datetime.timedelta(days=freeday)
                ftoday=today_date.strftime('%Y-%m-%d')
                ffuture=future_date.strftime('%Y-%m-%d')
                ser={'user':session['username'],'start':ftoday,'end':ffuture,'subtype':"free"}
                subscriptionperiod_collection.insert_one(ser)
            return redirect(url_for('index'))
        
        return 'That username or email already exists!'

    return render_template('registration.html')


@app.route('/user_profile')
def user_profile():
   
   
    if 'username' not in session:
        # Redirect to login if the user is not logged in
        return redirect(url_for('login'))
    #print('fsdfdsfsd')  
    user =users_collection.find_one({'username' : session['username']})
    print(user)
    user['end']='None'
    user['subtype']='None'
    sub=subscriptionperiod_collection.find_one({'user':session['username']})
    if sub:
        user['end']=sub['end']
        user['subtype']=sub['subtype']
    return render_template('user_profile.html', user=user)
@app.route('/termsandconditions')
def termsandconditions():

    return render_template('termandcnd.html')


@app.route('/aboutus')
def aboutus():
    return render_template('aboutus.html')

@app.route('/refundpolicy')
def refundpolicy():
    return render_template('refundpolicy.html')

@app.route('/contactus')
def contactus():
    return render_template('contactus.html')

@app.route('/pricing')
def pricing():
    month_1='1101'
    print(request.form)
    return render_template('subscribeman.html',action_url=url_for('pay', plan=month_1))

@app.route("/pay",methods=['POST'])
def pay():

    #global payment, name, units
    if 'username' not in session:
        # Redirect to login if the user is not logged in
        return redirect(url_for('login'))
    #print('fsdfdsfsd')  
    k=dict(request.form)
    if '1month' in k['price']:
        pay=299900
        days=30
    elif '3month' in k['price']:
        pay=854715
        days=90
    elif '6month' in k['price']:
        pay=1620000
        days=180
    elif '12month' in k['price']:
        pay=3060000
        days=365
    elif '12_month' in k['price']:
        pay=599900
        days=365
    elif '13month' in k['price']:
        pay=649900
        days=365
    user =users_collection.find_one({'username' : session['username']})



    name = user['username']#request.form.get("username")
    #units = int(request.form.get("units"))
    client = razorpay.Client(auth=(secret_key.key_id, secret_key.key_secret))

    data = {"amount": pay, "currency": "INR", "receipt": "#11"}
    payment = client.order.create(data=data)
    user_dets = {
        "name": name,
        "email": user["email"],
        "ph_nm": user["mobile"],
        "duration":days,
        "payment": payment
    }

    return render_template("pay.html", details=user_dets,key=secret_key.key_id)



@app.route("/pay/verify", methods=["GET", "POST"])
def pay_verify():
    client = razorpay.Client(auth=(secret_key.key_id, secret_key.key_secret))
    payment_id = request.form.get("payment_id")
    order_id = request.form.get("order_id")
    signature = request.form.get("signature")
    duration = request.form.get("duration")
    params_dict = {
        'razorpay_order_id': order_id,
        'razorpay_payment_id': payment_id,
        'razorpay_signature': signature
    }
    # Try and expect block to save the details.
    res = client.utility.verify_payment_signature(params_dict)
    
    print(request.form)
    data = {
    "time":datetime.datetime.now(),
    "user":session['username'],
        "order_id": order_id,
        "payment_id": payment_id,
        "status": res
    }
    print(session['username'])
    print(data)
    payreceipt_collection.insert_one(data)
    sub=subscriptionperiod_collection.find_one({'user':session['username']})
    if sub:
        startdate = datetime.datetime.strptime(sub['start'], '%Y-%m-%d')
        if datetime.datetime.strptime(sub['end'], '%Y-%m-%d') >= datetime.datetime.now():
            enddate = datetime.datetime.strptime(sub['end'], '%Y-%m-%d')+ datetime.timedelta(days=int(duration))
        else:
            enddate = datetime.datetime.now()+ datetime.timedelta(days=int(duration))
        usertye='paid'
        ftoday=startdate.strftime('%Y-%m-%d')
        ffuture=enddate.strftime('%Y-%m-%d')
        ser={'user':session['username'],'start':ftoday,'end':ffuture,'subtype':usertye}
        subscriptionperiod_collection.update_one({'user': session['username']}, {'$set': ser})
    else:
        today_date = datetime.datetime.now().date()
        future_date = today_date + datetime.timedelta(days=int(duration))
        ftoday=today_date.strftime('%Y-%m-%d')
        ffuture=future_date.strftime('%Y-%m-%d')
        ser={'user':session['username'],'start':ftoday,'end':ffuture,'subtype':"paid"}
        subscriptionperiod_collection.insert_one(ser)
    flash("Payment was Successfully")
    return redirect(url_for('index'))
    #return render_template('verification.html', data=data)




@app.route("/pay/fail")
def pay_failure():
    flash("Payment couldn't go through and failed due to some reason.")
    return redirect(url_for('index'))

@app.route('/privacypolicy')
def privacypolicy():
    return render_template('piracypolicy.html')

@app.route('/forgot_reset_password', methods=['GET', 'POST'])
def forgot_reset_password():
    if request.method == 'POST':
        email = str(request.form['email']).lower()
        users = get_user_collection()
        user = users.find_one({'email': email})

        if user:
            if ('reset_token' not in user):
                # Generate a unique token and save it to the user
                reset_token = generate_reset_token()
                users.update_one({'_id': user['_id']}, {'$set': {'reset_token': reset_token}})

                # Send an email with the reset link
                send_reset_email(email, reset_token)

                return 'An email with instructions to reset your password has been sent to your email address.'
            elif ('reset_token'  in user) and user['reset_token']==None:
                # Generate a unique token and save it to the user
                reset_token = generate_reset_token()
                users.update_one({'_id': user['_id']}, {'$set': {'reset_token': reset_token}})

                # Send an email with the reset link
                send_reset_email(email, reset_token)

                return 'An email with instructions to reset your password has been sent to your email address.'
            else:
                return 'A password reset email has already been sent. Check your email.'
        else:
            return 'No user found with that email address.'

    return render_template('forgot_reset_password.html')

@app.route('/reset_password/<reset_token>', methods=['GET', 'POST'])
def reset_password(reset_token):
    users = get_user_collection()
    user = users.find_one({'reset_token': reset_token})

    if user:
        if request.method == 'POST':
            new_password = request.form['new_password']
            confirm_password = request.form['confirm_password']

            if new_password == confirm_password:
                # Update the password and remove the reset token
                hashpass = bcrypt.hashpw(new_password.encode('utf-8'), bcrypt.gensalt())
                users.update_one({'_id': user['_id']}, {'$set': {'password': hashpass, 'reset_token': None}})
                return 'Your password has been successfully reset. You can now log in with your new password.'

            return 'Passwords do not match.'

        return render_template('reset_password.html', reset_token=reset_token)

    return 'Invalid or expired reset token.'

if __name__ == '__main__':
    #redine()
    #redine1()
    ssl_context = ('cert.pem', 'key.pem')
    #app.run(host='0.0.0.0',port=5001,debug=False)
    socketio.run(app,port=5000)
    #app.run(host='0.0.0.0',ssl_context=ssl_context, port=443,debug=False)
    #serve(app, host='0.0.0.0', port=50100, threads=1)
    #ssl_context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    #ssl_context.load_cert_chain('cert.pem', 'key.pem')

    # Serve your Flask app using Waitress with SSL
    #serve(app, host='0.0.0.0', port=443)#, ssl_context=ssl_context)