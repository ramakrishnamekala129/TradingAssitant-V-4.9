# -*- coding: utf-8 -*-
"""
Created on Sat Dec 28 23:07:39 2024

@author: ramak
"""

import MetaTrader5 as mt5  
import pandas as pd  
import numpy as np  
import ollama  
import json  

class AdvancedXAUUSDTrader:  
    def __init__(self, symbol='XAUUSD'):  
        self.symbol = symbol  
        self.initialize_mt5()  
        self.df = self.fetch_historical_data()  

    def initialize_mt5(self):  
        if not mt5.initialize():  
            raise Exception("MT5 Initialization Failed")  

    def fetch_historical_data(self, timeframe=mt5.TIMEFRAME_M15, num_candles=1000):  
        rates = mt5.copy_rates_from_pos(self.symbol, timeframe, 0, num_candles)  
        df = pd.DataFrame(rates)  
        df['time'] = pd.to_datetime(df['time'], unit='s')  
        df.set_index('time', inplace=True)  
        return df  

    def compute_fractals_and_zones(self, period=10):  
        """  
        Compute fractals and trading zones based on the rkindicator.py approach  
        """  
        # Identify High and Low Fractals  
        def is_high_fractal(data, idx, period):  
            try:  
                return all(data.iloc[idx-i]['high'] < data.iloc[idx]['high'] for i in range(1, period+1)) and \
                       all(data.iloc[idx+i]['high'] < data.iloc[idx]['high'] for i in range(1, period+1))  
            except:  
                return False  

        def is_low_fractal(data, idx, period):  
            try:  
                return all(data.iloc[idx-i]['low'] > data.iloc[idx]['low'] for i in range(1, period+1)) and \
                       all(data.iloc[idx+i]['low'] > data.iloc[idx]['low'] for i in range(1, period+1))  
            except:  
                return False  

        # Identify Fractal Zones  
        self.df['High_Fractal'] = [is_high_fractal(self.df, i, period) for i in range(len(self.df))]  
        self.df['Low_Fractal'] = [is_low_fractal(self.df, i, period) for i in range(len(self.df))]  

        return self.df  

    def calculate_vwap(self):  
        """  
        Calculate Volume Weighted Average Price (VWAP)  
        """  
        typical_price = (self.df['high'] + self.df['low'] + self.df['close']) / 3  
        self.df['VWAP'] = (typical_price * self.df['tick_volume']).cumsum() / self.df['tick_volume'].cumsum()  
        return self.df  

    def detect_divergence(self, indicator='RSI', length=14):  
        """  
        Detect price and indicator divergences  
        """  
        # Calculate RSI if not already present  
        if 'RSI' not in self.df.columns:  
            delta = self.df['close'].diff()  
            gain = (delta.where(delta > 0, 0)).rolling(window=length).mean()  
            loss = (-delta.where(delta < 0, 0)).rolling(window=length).mean()  
            rs = gain / loss  
            self.df['RSI'] = 100 - (100 / (1 + rs))  

        def find_divergence():  
            bullish_divergence = []  
            bearish_divergence = []  

            for i in range(len(self.df)):  
                # Look back 20 periods  
                lookback = max(0, i-20)  
                
                # Check for bullish divergence  
                if (self.df['RSI'].iloc[i] > self.df['RSI'].iloc[lookback]) and \
                   (self.df['close'].iloc[i] < self.df['close'].iloc[lookback]):  
                    bullish_divergence.append(True)  
                else:  
                    bullish_divergence.append(False)  

                # Check for bearish divergence  
                if (self.df['RSI'].iloc[i] < self.df['RSI'].iloc[lookback]) and \
                   (self.df['close'].iloc[i] > self.df['close'].iloc[lookback]):  
                    bearish_divergence.append(True)  
                else:  
                    bearish_divergence.append(False)  

            return bullish_divergence, bearish_divergence  

        bullish, bearish = find_divergence()  
        self.df['Bullish_Divergence'] = bullish  
        self.df['Bearish_Divergence'] = bearish  
        return self.df  

    def compute_cumulative_volume_delta(self):  
        """  
        Calculate Cumulative Volume Delta  
        """  
        self.df['CVD'] = (  
            np.where(self.df['close'] > self.df['open'], self.df['tick_volume'], -self.df['tick_volume'])  
        ).cumsum()  
        return self.df  

    def generate_comprehensive_signals(self):  
        """  
        Combine multiple indicators to generate trading signals  
        """  
        # Apply all indicator calculations  
        self.compute_fractals_and_zones()  
        self.calculate_vwap()  
        self.detect_divergence()  
        self.compute_cumulative_volume_delta()  

        # Advanced Signal Generation Logic  
        def determine_signal(row):  
            # Multiple condition checks  
            conditions = [  
                row['Bullish_Divergence'] and row['close'] > row['VWAP'],  
                row['Bearish_Divergence'] and row['close'] < row['VWAP'],  
                row['High_Fractal'] and row['CVD'] > 0,  
                row['Low_Fractal'] and row['CVD'] < 0  
            ]  
            
            signal_map = {  
                conditions[0]: 'STRONG BUY',  
                conditions[1]: 'STRONG SELL',  
                conditions[2]: 'MODERATE BUY',  
                conditions[3]: 'MODERATE SELL'  
            }  
            
            return next((signal for cond, signal in signal_map.items() if cond), 'NEUTRAL')  

        self.df['Advanced_Signal'] = self.df.apply(determine_signal, axis=1)  
        
        # LLM Enhanced Analysis (Optional)  
        try:  
            llm_insights = self.generate_llm_insights()  
            print("LLM Insights:", llm_insights)  
        except Exception as e:  
            print(f"LLM Analysis Error: {e}")  

        return self.df[['close', 'VWAP', 'RSI', 'CVD', 'Advanced_Signal']]  

    def generate_llm_insights(self):  
        """  
        Generate trading insights using a Local Language Model  
        """  
        recent_data = self.df.tail(20)  
        context = f"""  
        Analyze XAUUSD Trading Data:  
        Closing Prices: {recent_data['close'].tolist()}  
        VWAP: {recent_data['VWAP'].tolist()}  
        RSI: {recent_data['RSI'].tolist()}  
        Cumulative Volume Delta: {recent_data['CVD'].tolist()}  

        Provide a nuanced trading recommendation considering multiple technical indicators.  
        """  
        
        response = ollama.chat(  
            model='llama2',  
            messages=[  
                {  
                    'role': 'system',   
                    'content': 'You are an advanced financial trading assistant analyzing multiple technical indicators.'  
                },  
                {  
                    'role': 'user',   
                    'content': context  
                }  
            ]  
        )  
        
        return response['message']['content']  

    def save_signals(self, filename='xauusd_advanced_signals.csv'):  
        """  
        Save generated signals to a CSV file  
        """  
        signals = self.generate_comprehensive_signals()  
        signals.to_csv(filename)  
        print(f"Advanced Signals saved to {filename}")  
        return signals  

def main():  
    trader = AdvancedXAUUSDTrader()  
    signals = trader.save_signals()  
    print(signals)  
    return signals
if __name__ == "__main__":  
    signals=main()




