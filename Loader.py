import os
import requests
import aiohttp
import logging
import asyncio
import json
from json import JSONEncoder
import pandas as pd
from io import StringIO
from datetime import datetime
import pathlib

logger = logging.getLogger(__name__)
logging.basicConfig(
    level=logging.DEBUG,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)

class TradingPair:
    def __init__(self, name : str, is_trading : bool, base_asset : str, quote_asset : str) -> None:
        self.name = name
        self.is_trading = is_trading
        self.base_asset = base_asset
        self.quote_asset = quote_asset

class Loader:
    def __init__(self) -> None:
        self._valid_intervals = ["1s", "15s", "1m", "3m", "5m", "15m", "30m", "1h", "2h", "4h", "6h", "8h", "12h", "1d", "3d", "1w", "1M"]
        self._root_url = "https://api.binance.com/api/v3/"
        self._curent_limit = 0
        self._API_limit = 0
        self._logger = logging.getLogger(f"{__name__}.Loader")
        self._logger.info("Initialized Loader")
        self._trading_pairs = []
        self._output_folder = ""
        self._is_done = False
    

    async def load_data(self, interval : str, outpath : str = "",
                        only_active : bool = False,
                        must_contain : str = "",
                        max_open_files : int = 20) -> None:
        
        if interval not in self._valid_intervals:
            self._logger.error(
                f"Invalid interval \"{interval}\". Options are: {self._valid_intervals}"
            )
            return
        
        root_path = pathlib.Path(__file__).parent.resolve() if outpath == "" else outpath
        self._logger.info(f"Rootpath set to: {root_path}")
        self._setup_folder(root_path, interval)
        self._trading_pairs = self._get_trading_pairs(
            only_active,
            must_contain,
        )
        async with aiohttp.ClientSession() as session:
            self._session = session
            sem = asyncio.Semaphore(max_open_files)
            tasks = [self._download_pair(sem, trading_pair.name, interval) for trading_pair in self._trading_pairs]

            await asyncio.gather(*tasks)

        self._is_done = True

    def _setup_folder(self, root_path : str, interval : str) -> None:
        self._output_folder = os.path.join(root_path, "data",  f"Interval_{interval}")

        if os.path.exists(self._output_folder):
            self._logger.info("Found previous data.")
        else:
            os.mkdir(self._output_folder)

    def _get_trading_pairs(self, only_active : bool = False,  must_contain : str = "") -> list[TradingPair]:
        endpoint = self._root_url + "exchangeInfo"
        pairs = []
        request = requests.get(endpoint)
        if request.ok:
            response_json = json.loads(request.text)
            limits = response_json["rateLimits"]
            self._API_limit = next((item['limit'] for item in limits if item['rateLimitType'] == 'REQUEST_WEIGHT'), 0)
            self._logger.info(f"Setting rate limit to {self._API_limit} requests per minute.")
            server_time = datetime.fromtimestamp(response_json["serverTime"]/1000)
            asyncio.create_task(self._reset_used_weigth(server_time.second))

            pairs = [TradingPair(
                symbol["symbol"],
                symbol["status"],
                symbol["baseAsset"],
                symbol["quoteAsset"])
                for symbol in response_json["symbols"]]

            pairs = [p for p in pairs if must_contain in p.name]

            if only_active:
                pairs = [p for p in pairs if p.is_trading]

        return pairs

    
    async def _request_data(self, request_string : str) -> pd.DataFrame:
        async with self._session.get(request_string, timeout=100) as request:
            self._logger.debug(f"Requesting data from {request_string}")

            if request.ok:
                self._curent_limit = int(request.headers["x-mbx-used-weight"])
                resp_text = await request.text()
                dataframe = pd.read_json(StringIO(resp_text))
                colls = [
                    "open_time",
                    "open_price",
                    "high_price",
                    "low_price",
                    "close_price",
                    "volume",
                    "close_time",
                    "quote_asset_volume",
                    "number_of_trades",
                    "taker_buy_base_asset_volume",
                    "taker_buy_quote_asset_volume",
                    "ignore"]
                if len(dataframe) == 0:
                    dataframe = pd.DataFrame(columns=colls)
                else:
                    dataframe.columns = colls

                dataframe.drop(["ignore"], axis=1, inplace= True)
                return dataframe

            if request.status_code == requests.codes.TOO_MANY_REQUESTS:
                self._logger.error("Too many requests!")
                exit()

            if request.status_code == 418:
                self._logger.error("IP is banned!")
                exit()

            else:
                self.logger.error(f"{request.status_code}")

    async def _reset_used_weigth(self, server_seconds_into_minute : int) -> None:
        #just in case the server time does not match the client time 
        clock_offset = server_seconds_into_minute - datetime.now().second

        while not self._is_done:
            seconds_into_minute = datetime.now().second
            current_server_secs = seconds_into_minute + clock_offset
            seconds_until_reset = 60 - (current_server_secs % 60)
            await asyncio.sleep(seconds_until_reset)
            self._curent_limit = 0

    async def _download_pair(self, semaphore : asyncio.Semaphore, 
                             pair_name : str, interval : str,
                             datapoints_to_save_after : int = 10000) -> None:
        
        async with semaphore:
            path = os.path.join(self._output_folder, f"{pair_name}.csv")
            new_datapoints = 0

            if os.path.isfile(path): #if there is previous data already downloaded
                downloaded_data = pd.read_csv(path)
                self._logger.info(f"Found previous data of {pair_name}.")

            else: #download first without endtime parameter
                while True: #handle older datapoints
                    if self._curent_limit < self._API_limit * 0.9:
                        downloaded_data = await self._request_data(
                            self._root_url + 
                            f"klines?symbol={pair_name}&interval={interval}&limit=1000"
                        )
                        break
                    await asyncio.sleep(1)


            oldest_datapoint = downloaded_data.open_time.iloc[0]
            newest_datapoint = downloaded_data.open_time.iloc[-1]

            while True: #handle older datapoints
                if self._curent_limit < self._API_limit * 0.9:
                    older_data = await self._request_data(
                        self._root_url + 
                        f"klines?symbol={pair_name}&interval={interval}&endTime={oldest_datapoint-1}&limit=1000"
                    )
                    downloaded_data = pd.concat([older_data, downloaded_data], axis=0)
                    oldest_datapoint = downloaded_data.open_time.iloc[0]
                    new_datapoints = new_datapoints + 1000

                    if new_datapoints >= datapoints_to_save_after:
                        downloaded_data.to_csv(path, index=False)
                        new_datapoints = 0

                    if len(older_data) < 1000: #if there is no older data available
                        break
                else:
                    await asyncio.sleep(1)

            while True: #handle newer datapoints
                if self._curent_limit < self._API_limit * 0.9:
                    newer_data = await self._request_data(
                        self._root_url +
                        f"klines?symbol={pair_name}&interval={interval}&startTime={newest_datapoint+1}&limit=1000"
                    )
                    downloaded_data = pd.concat([downloaded_data, newer_data], axis=0)
                    newest_datapoint = downloaded_data.open_time.iloc[-1]
                    new_datapoints = new_datapoints + 1000
                    if new_datapoints >= datapoints_to_save_after:
                        downloaded_data.to_csv(path, index=False)
                        new_datapoints = 0
                    if len(newer_data) < 1000: #if there is no newer data available
                        break
                else:
                    await asyncio.sleep(1)

            downloaded_data.to_csv(path, index=False)
            self._logger.info(f"Download of {pair_name} completed.")


l = Loader()
asyncio.run(l.load_data("15m", only_active=True, must_contain="BTC"))
