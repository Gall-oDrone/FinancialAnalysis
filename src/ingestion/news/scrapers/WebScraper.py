import sys, os, csv

# Resolve sibling top-level packages (Storage/, BitsoApi/) from this file's location so the
# import works regardless of the current working directory (notebook dir, repo root, papermill).
# The legacy cwd-relative entries are kept for backwards compatibility.
_REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', '..', '..'))
for _p in (os.path.join(_REPO_ROOT, 'Storage'), os.path.join(_REPO_ROOT, 'BitsoApi'),
           '../../Storage', '../../BitsoApi'):
    if _p not in sys.path:
        sys.path.append(_p)

import time
import json
import pandas as pd
import uuid
import pgConn
import PostgresSQL_table_queries

try:
    import ApiModel  # BitsoApi/ApiModel.py — only needed by StocksScrapper.get_available_books()
except ImportError as _api_model_err:
    ApiModel = None
    _API_MODEL_IMPORT_ERROR = _api_model_err
    print(f"Warning: BitsoApi.ApiModel not importable ({_api_model_err}); "
          "StocksScrapper.get_available_books() will be unavailable.")

from datetime import datetime, timedelta

from selenium import webdriver
from selenium.common.exceptions import TimeoutException, NoSuchElementException
from selenium.webdriver.common.by import By
from selenium.webdriver.common.action_chains import ActionChains
from selenium.webdriver.common.keys import Keys
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.chrome.service import Service
from selenium.webdriver.firefox.service import Service as FirefoxService
from selenium.webdriver.common.by import By
from selenium.webdriver.chrome.service import Service as ChromeService

from webdriver_manager.chrome import ChromeDriverManager
from webdriver_manager.firefox import GeckoDriverManager

try:
    from ingestion.news.selectors.stock_collector_selectors import (
        YahooFinanceStockSelectors,
        find_element_with_fallbacks,
        find_element_with_fallbacks_return_selector,
        find_element_with_fallbacks_or_save_dom,
    )
except ImportError:
    from ..selectors.stock_collector_selectors import (
        YahooFinanceStockSelectors,
        find_element_with_fallbacks,
        find_element_with_fallbacks_return_selector,
        find_element_with_fallbacks_or_save_dom,
    )


class Scrapper:
    def __init__(self, debug=False, keepBrowserOpen=False, topics=[]):
        # Initialize the Selenium WebDriver with default options
        self.debug = debug
        self.keepBrowserOpen = keepBrowserOpen
        self.set_driver_options()
        self.topics = topics
        self.driver = webdriver.Chrome(service=ChromeService(ChromeDriverManager().install()), options=self.options)
        self.df_store = DataFrameStore()
        self.db_conn = None

    def initDB(self, db_type, tablename, dbname, user, table_query):
        if db_type == 'postgres':
            self.db_conn = pgConn.PgConn(tablename, dbname, user)
            self.db_conn.init_db(table_query)
        
    def set_driver_options(self):
        # Set desired options for the WebDriver
        self.options = webdriver.ChromeOptions()
        self.options.add_argument("--user-agent=Mozilla/5.0 (Macintosh; Intel Mac OS X 10_13_6) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/114.0.5735.90 Safari/537.36")
        self.options.add_argument("--window-size=1920,1080")
        self.options.add_argument("--disable-extensions")
        self.options.add_argument("--proxy-server='direct://'")
        self.options.add_argument("--proxy-bypass-list=*")
        self.options.add_argument("--start-maximized")
        if self.debug == False:
            self.options.add_argument('--headless')
        self.options.add_argument('--disable-gpu')
        self.options.add_argument('--disable-dev-shm-usage')
        self.options.add_argument('--no-sandbox')
        self.options.add_argument('--ignore-certificate-errors')

    def generate_random_id(self):
        from storage.postgres.id_utils import random_bigint_id
        return random_bigint_id()
    
    def isAtBottom(self, max_scrolls=1):
        print("Scrolling down...", end='', flush=True)
        driver = self.driver
        lastHeight = driver.execute_script("return document.documentElement.scrollHeight")
        while True:
            driver.execute_script("var scrollingElement = (document.scrollingElement || document.body);scrollingElement.scrollTop = scrollingElement.scrollHeight;")
            driver.execute_script("window.scrollTo(0, document.documentElement.scrollHeight);")
            time.sleep(1)
            height = driver.execute_script("return document.documentElement.scrollHeight")
            driver.execute_script("window.scrollTo(0, " + str(height) + ");")
            if lastHeight == height:
                print("finished")
                break
            lastHeight = height
            #max_scrolls -= 1
        
    def getText(self, el):
        try:
            return el.text
        except Exception as e:
            print("error during getting text from html el:", e)

    def extractToText(self, html_element):
        print("extractToText reached")
        wait = WebDriverWait(self.driver, 3.0)
        extracted_text = ''
        try:
            wait.until(EC.presence_of_element_located((By.XPATH, html_element)))
            print("html_element: ", html_element)
            extracted_text = self.driver.find_element(By.XPATH, html_element).text
            print("extracted_text: ", extracted_text)
        except Exception as e:
            print("error during extract_to_text trying alt:", e)
            try:
                html_element = '/html/body/div[1]/div/div/div[1]/div/div[3]/div[1]/div/div[1]/div/div/div/div[1]/h1'
                wait.until(EC.presence_of_element_located((By.XPATH, html_element)))
                print("html_element: ", html_element)
                extracted_text = self.driver.find_element(By.XPATH, html_element).text
                print("extracted_text: ", extracted_text)
            except Exception as e:
                print("error during extract_to_text 2nd:", e)
        return extracted_text

    def printXPathAndClass(self, el):
        # Get the XPath of the element
        element_xpath = el.get_attribute("xpath")
        print("Element XPath:", element_xpath)

        # Get the class attribute of the element
        element_class = el.get_attribute("class")
        print("Element Class:", element_class)
    
    def printChildHTMLElements(self, el):
        # Find and print all child elements of the <li> element
        child_elements = el.find_elements(By.XPATH, "./*")
        for child_element in child_elements:
            print(child_element.get_attribute("outerHTML"))
    
    def getHref(self, el):
        # Assuming div_child_4 is the h3 element
        # Find the nested anchor element within the h3 element using XPath
        anchor_element = el.find_element(By.XPATH, ".//a")

        # Retrieve the href attribute value from the anchor element
        href_value = anchor_element.get_attribute("href")

        # Print or use the href value as needed
        print("Href:", href_value)
        return href_value
   
    def selectHTMLElement(self, root_el, query_by, query_html_el):
        return root_el.find_element(query_by, query_html_el)
    
    def selectHTMLElements(self, root_el, query_by, query_html_el):
        return root_el.find_elements(query_by, query_html_el)
    
    def printDataframe(self):
        print("-------------------------------------------------------------------------")
        print("on printDataframe()")
        print("-------------------------------------------------------------------------")
        # Iterate through each row
        for index, row in self.df_store.data_frame.iterrows():
            print(row)
     
    def storeToDatabase(self):
        print("-------------------------------------------------------------------------")
        print("storing to Database")
        print("-------------------------------------------------------------------------")
        self.db_conn.reopen_connection()    
        header = self.df_store.data_frame_header
        for index, row in self.df_store.data_frame.iterrows():
            self.db_conn.save_to_postgres(row, header)
                        
    def quit_driver(self):
        # Close the WebDriver
        self.driver.quit()
    
    def load_url(self, target_url):
        print("-------------------------------------------------------------------------")
        print(f"loading target url {target_url} ...", end='', flush=True)
        try:
            self.driver.get(target_url)
            print("successed")
        except Exception as nse:
            print("failed")
            print(nse)
            print("-----")
            print(str(nse))
            print("-----")
            print(nse.args)
            print("=====")
        print("-------------------------------------------------------------------------")
        
    @staticmethod
    def is_stale_row_data(row_data):
        if not row_data or len(row_data) != 7:
            return True
        return all(not str(cell).strip() for cell in row_data)

    @staticmethod
    def extract_row_cells(row):
        columns = row.find_elements(By.TAG_NAME, "td")
        return [
            column.text.strip()
            for column in columns
            if column.text.strip() and column.text.strip() != "-"
        ]

    def parse_date(self, date_str):
        if not date_str or not str(date_str).strip():
            raise ValueError("empty date string")

        month_dict = {
            "Jan": "01",
            "Feb": "02",
            "Mar": "03",
            "Apr": "04",
            "May": "05",
            "Jun": "06",
            "Jul": "07",
            "Aug": "08",
            "Sep": "09",
            "Oct": "10",
            "Nov": "11",
            "Dec": "12",
        }

        date_str = str(date_str).replace(",", "").strip()
        parts = date_str.split()
        if len(parts) != 3:
            raise ValueError(f"invalid date format: {date_str!r}")

        month, day, year = parts
        month_number = month_dict[month]
        formatted_date_str = f"{year}-{month_number}-{day}"
        return datetime.strptime(formatted_date_str, "%Y-%m-%d")

    def parse_row_data(self, row_data):
        if self.is_stale_row_data(row_data):
            print("error during parsing data: stale/empty row_data:", row_data)
            return None
        try:
            row_data = [item.replace(",", "") if isinstance(item, str) else item for item in row_data]
            row_data[0] = self.parse_date(row_data[0])
            row_data[1] = float(row_data[1])
            row_data[2] = float(row_data[2])
            row_data[3] = float(row_data[3])
            row_data[4] = float(row_data[4])
            row_data[5] = float(row_data[5])
            row_data[6] = int(row_data[6])
            return row_data
        except Exception as e:
            print("error during parsing data:", e, "row_data: ", row_data)
            return None

    def reload_book_table(self, target_url, max_retries=2):
        for attempt in range(1, max_retries + 1):
            print(f"Reloading page (attempt {attempt}/{max_retries})...")
            try:
                self.driver.refresh()
                WebDriverWait(self.driver, 15).until(
                    lambda d: d.execute_script("return document.readyState") == "complete"
                )
            except TimeoutException:
                self.load_url(target_url)
            time.sleep(2)
            table, _ = find_element_with_fallbacks_or_save_dom(
                self.driver,
                YahooFinanceStockSelectors.get_table_body_selectors(),
                url=target_url,
                data_folder="data",
            )
            if table is not None:
                return table
        print("ERROR: Table still unavailable after reload attempts")
        return None        
    
    def printInnerHTML(self, xpath):
        # Get the inner HTML of the specific element
        specific_element = self.driver.find_element(By.XPATH, xpath)

        inner_html = specific_element.get_attribute('innerHTML')

        # Print the inner HTML of the specific element
        print(inner_html)


    def printXPathAndClass(self, el):
        # Get the XPath of the element
        element_xpath = el.get_attribute("xpath")
        print("Element XPath:", element_xpath)

        # Get the class attribute of the element
        element_class = el.get_attribute("class")
        print("Element Class:", element_class)


'''
============================================================================================================
 DataFrame object class for storing raw text data from Yahoo Finance
============================================================================================================
'''
class DataFrameStore:
    def __init__(self, header=["id", "source", "category", "headline", "href", "summary", "content", "datetime"]):
        self._data_frame = None
        self.header = header
        self.row_index = None

    @property
    def data_frame(self):
        return self._data_frame

    @data_frame.setter
    def data_frame(self, df):
        if df is not None and not isinstance(df, pd.DataFrame):
            raise ValueError("DataFrame must be a pandas DataFrame object")
        self._data_frame = df

    @property
    def data_frame_header(self):
        return self.header
    
    def create_data_frame(self):
        self.data_frame = pd.DataFrame(columns=self.header)

    def update_data_frame(self, data):
        # Check if DataFrame exists
        if self.data_frame is None:
            self.create_data_frame()
            print("DataFrame is not initialized. Creating a DataFrame.")

        # Check if the number of columns matches the length of the data
        if len(self.header) != len(data):
            raise ValueError("Number of columns does not match the length of the data.")

        # Map dictionary keys to DataFrame headers and assign values
        mapped_data = {}
        for header in self.header:
            mapped_data[header] = data.get(header, None)

        # Convert mapped data to DataFrame and concatenate with existing DataFrame
        new_data = pd.DataFrame(mapped_data, index=[0])
        new_data = pd.DataFrame(new_data)

        # Concatenate new data with existing DataFrame
        self.data_frame = pd.concat([self.data_frame, new_data], ignore_index=True)
        
'''
============================================================================================================
 NewsScrapper class for srapping raw text data from Yahoo Finance
============================================================================================================
'''
class NewsScrapper(Scrapper):
    
    def calculate_datetime_from_ago_string(self, ago_string):
        # Split the string by spaces
        parts = ago_string.split()
        
        # Extract the value and unit from the string
        value = int(parts[0])
        unit = parts[1].lower()  # Convert unit to lowercase for easier comparison
        
        # Determine the timedelta to subtract based on the unit
        if unit.endswith('s'):  # Check if the unit ends with 's' (plural)
            unit = unit[:-1]  # Remove the 's' to get the singular form
            
        # Map units to corresponding timedelta function
        unit_to_timedelta = {
            'second': timedelta(seconds=1),
            'minute': timedelta(minutes=1),
            'hour': timedelta(hours=1),
            'day': timedelta(days=1),
            'yesterday': timedelta(days=1),
            'days': timedelta(days=1),
        }
        
        # Calculate the timedelta based on the unit
        if unit in unit_to_timedelta:
            timedelta_to_subtract = unit_to_timedelta[unit] * value
            # Calculate the datetime and timestamp
            current_datetime = datetime.now()
            calculated_datetime = current_datetime - timedelta_to_subtract
            calculated_timestamp = int(calculated_datetime.timestamp())
            return calculated_datetime, calculated_timestamp
        else:
            raise ValueError("Invalid time unit: {}".format(unit))
    
    def getMainHeadline(self, html_element):
        return self.extractToText(html_element)
    
    def setUlNewsDivContainer(self):
        return '/html/body/div[1]/div/div/div[1]/div/div[3]/div[1]/div/div[3]/div/ul/li[1]/div/div/div[2]'
    
    def setUlNewsSourceAndTimestamp(self):
        return '/html/body/div[1]/div/div/div[1]/div/div[3]/div[1]/div/div[3]/div/ul/li[1]/div/div/div[2]/div[2]'
    
    def extractUlNewsSourceAndTimestamp(self, el):
        query_by = By.TAG_NAME
        query_html_el = 'span'
        news_source = ''
        calculated_datetime = ''
        calculated_timestamp = ''
        els = self.selectHTMLElements(el, query_by, query_html_el)
        for i, el in enumerate(els):
            if i == 0:
                news_source = self.getText(el)
            elif i == 1:
                news_timestamp = self.getText(el)
                calculated_datetime, calculated_timestamp = self.calculate_datetime_from_ago_string(news_timestamp)
        print('news_source: ', news_source, ', calculated_datetime: ', calculated_datetime, ', calculated_timestamp', calculated_timestamp)
        return news_source
  
    def extractFullNewsSourceAndTimestamp(self, el):
        query_by = By.TAG_NAME
        query_html_el = 'time'
        class_attribute = 'datetime'
        news_source = ''
        news_datetime = ''
        el = self.selectHTMLElement(el, query_by, query_html_el)
        print('full news_datetime: ', el.get_attribute(class_attribute))
        text = el.get_attribute(class_attribute)
        return text
    
    def clickOnReadMoreArticle(self):
        # Find all elements with the class 'caas-readmore'
        readmore_buttons = self.driver.find_elements(By.CLASS_NAME, "collapse-button")

        # Check if any buttons were found
        if readmore_buttons:
            # Click on the first button found
            readmore_buttons[0].click()
        else:
            print("No buttons with class 'caas-readmore' found")
    
    def selectLiNewsElements(self, el):
        print("-------------------------------------------------------------------------")
        print("on selectLiNewsElements method")
        print("-------------------------------------------------------------------------")
        # html 'el' should be the list item (li) element
        query_by = By.XPATH
        query_html_el = './*'
        clickable_el = ''
        try:
            self.printXPathAndClass(el) # li js-stream-content Pos(r)
            div_parent = self.selectHTMLElements(el, query_by, query_html_el)
            for h, div_chlds1 in enumerate(div_parent):
                print("li div_childs loop h: ", h)
                self.printXPathAndClass(div_chlds1) # div | Py(14px) Pos(r)
                try:
                    div_chlds2 = self.selectHTMLElements(div_chlds1, query_by, query_html_el)
                    for i, div_child_3 in enumerate(div_chlds2):
                        print("div_chlds2 loop i: ", i)
                        if i == 0:
                            self.printXPathAndClass(div_child_3) # Cf
                            div_chlds3 = self.selectHTMLElements(div_child_3, query_by, query_html_el)
                            for j, div_child_4 in enumerate(div_chlds3):
                                if j == 1:
                                    try:
                                        div_chlds3 = self.selectHTMLElements(div_child_3, query_by, query_html_el)
                                        for k, div_child_4 in enumerate(div_chlds3):
                                            print("div_chlds3 loop, k= ", k)
                                            if k == 1:
                                                self.printXPathAndClass(div_child_4) # Ov(h) Pend(44px) Pstart(25px)
                                                div_chlds4 = self.selectHTMLElements(div_child_4, query_by, query_html_el)
                                                # Initialize an empty dictionary to store data for each div_child_5 elements
                                                news_item = {}
                                                news_item["id"] = self.generate_random_id()
                                                for l, div_child_5 in enumerate(div_chlds4):
                                                    print("div_chlds4 loop, l= ", l)
                                                    if l == 0:
                                                        self.printXPathAndClass(div_child_5)
                                                        news_item['category'] = self.getText(div_child_5)
                                                    elif l == 1:
                                                        print("Test: ", self.getText(div_child_5))
                                                        if 'yesterday' in self.getText(div_child_5) or 'days' in self.getText(div_child_5):
                                                            print("News published 'yesterday' or on 'x days' ago reached")
                                                            return
                                                        news_source = self.extractUlNewsSourceAndTimestamp(div_child_5)
                                                        news_item['source'] = news_source
                                                    elif l == 2:
                                                        news_item['headline'] = self.getText(div_child_5)
                                                        news_href = self.getHref(div_child_5)
                                                        news_item['href'] = news_href
                                                    elif l == 3:
                                                        news_item['summary'] = self.getText(div_child_5)
                                                        news_item['content'] = pd.NA
                                                        news_item['datetime'] = pd.NA
                                                        self.df_store.update_data_frame(news_item)
                                                        return
                                    except Exception as e:
                                        print('While defining div_chlds3 on selectLiNewsElements, error is: ', e)
                except Exception as e:
                    print('While defining div_childs1, error is: ', e)

        except Exception as e:
            print('While defining div_parent, error is: ', e)

    def selectFullNewsElements(self, el):
        print("-------------------------------------------------------------------------")
        print('on selectFullNewsElements() method')
        print("-------------------------------------------------------------------------")
        # html 'el' should be a list of div elements from the class 'caas-content-wrapper'
        # el = '/html/body/div[4]/div/div/div/div[2]/div[1]/div/div[1]/div/article/div/div/div/div/div/div[2]'
        query_by = By.XPATH
        query_html_el = './*'
        news_item = {}
        try:
            div_parent = el # caas-content wafer-sticky
            for div_child in div_parent:
                print("full_div_parent loop")
                self.printXPathAndClass(div_child) # caas-content-wrapper neo-grid-container
                div_chlds2 = self.selectHTMLElements(div_child, query_by, query_html_el)
                for i, div_child_2 in enumerate(div_chlds2):
                    print("full_div_chlds2 loop, i=", i)
                    try:
                        if i == 0:
                            self.printXPathAndClass(div_child_2) # col-neofull-offset-3-span-8
                            div_chlds3 = self.selectHTMLElements(div_child_2, query_by, query_html_el)
                            for j, div_child_3 in enumerate(div_chlds3): 
                                print("full_div_chlds3 loop, j=", j)
                                if j == 2:
                                    self.printXPathAndClass(div_child_3) # caas-content-byline-wrapper
                                    div_chlds4 = self.selectHTMLElements(div_child_3, query_by, query_html_el)
                                    for l, div_child_4 in enumerate(div_chlds4): 
                                        print("full_div_chlds4 loop, l=", l)
                                        if l == 0:
                                            self.printXPathAndClass(div_child_4) # caas-attr
                                            div_chlds5 = self.selectHTMLElements(div_child_4, query_by, query_html_el)
                                            for m, div_child_5 in enumerate(div_chlds5): 
                                                print("full_div_chlds5 loop, m=", m)
                                                if m == 0: 
                                                    self.printXPathAndClass(div_child_5) # caas-attr-meta
                                                    div_chlds6 = self.selectHTMLElements(div_child_5, query_by, query_html_el)
                                                    for n, div_child_6 in enumerate(div_chlds6): 
                                                        if n == 1:
                                                            self.printXPathAndClass(div_child_6) # caas-attr-time-style
                                                            news_item['datetime'] = self.extractFullNewsSourceAndTimestamp(div_child_6)
                                                            self.df_store.data_frame.at[self.df_store.row_index, "datetime"] = news_item['datetime']
                        elif i == 1 or div_child_2.get_attribute("caas-body"):
                            print("div_child_2 loop, i=", i)
                            self.printXPathAndClass(div_child_2) # morpheusGridBody col-neofull-offset-3-span-8
                            news_item['content'] = self.getText(div_child_2)
                            self.df_store.data_frame.at[self.df_store.row_index, "content"] = news_item['content']

                    except Exception as e:
                                print('While defining div_p1 on Full news, error is: ', e)

        except Exception as e:
            print('While defining div_parent, error is: ', e)
    
    def viewFullNewsArticle(self):
        #el.click()
        query_html_el='caas-body-content'
        # /html/body/div[3]/div/div/div/div[2]/div[1]/div/div[1]/div/article/div
        query_by=By.CLASS_NAME
        wait = WebDriverWait(self.driver, 1)
        try:
            el = wait.until(EC.presence_of_element_located((query_by, query_html_el)))
            self.printXPathAndClass(el)
            self.clickOnReadMoreArticle()
            query_html_el = 'caas-content-wrapper'
            el = self.selectHTMLElements(el, query_by, query_html_el)
            self.selectFullNewsElements(el)
        except Exception as e:
                print("error couldn't load full news article:", e)
                
    def selectUnorderList(self, html_element=''):
        html_element='/html/body/div[1]/div/div/div[1]/div/div[3]/div[1]/div/div[3]/div/div/div/ul'
        show_text = False
        print("In selectUnorderList method")
        print("html element:", html_element)
        ul_element = self.driver.find_element(By.XPATH, html_element)
        list_items = ul_element.find_elements(By.TAG_NAME, 'li')
        # Loop through each list item
        for li in list_items:
            if show_text == True:
                # Extract and print the text content of each list item
                li_text = li.text
                print("li text element: ", li_text)
            self.selectLiNewsElements(li)
        
    def loadFullNewsStory(self):
        # Clicks on the button to show the full news
        el = '/html/body/div[3]/div[1]/div/main/div[1]/div/div/div/div/article/div/div/div/div/div/div[2]/div[3]/div/button'
        body_class = 'caas-body'

    def setFullNewContainer(self):
        return '/html/body/div[4]/div/div/div/div[2]/div[1]/div/div[1]/div/article/div/div/div/div/div/div[2]'
    
    def getNewsContentDivContainer(self):
        # div element that contains full news body
        return '/html/body/div[3]/div[1]/div/main/div[1]/div/div/div/div/article/div/div/div/div/div/div[2]/div[3]'

    def getTextContent(self, el):
        div_element = self.driver.find_element(By.XPATH, el)

        # Locate all <p> and <h2> elements within the div
        p_and_h2_elements = div_element.find_elements(By.XPATH, './/p | .//h2')

        # Loop through each <p> and <h2> element
        for element in p_and_h2_elements:
            # Extract and print the text content of each element
            element_text = element.text
            print("Element Text:", element_text)
    
    def retrieveFullNewsArticle(self):
        print("-------------------------------------------------------------------------")
        print("on retrieveFullNewsArticle()")
        print("-------------------------------------------------------------------------")
        # Iterate through each row
        for index, row in self.df_store.data_frame.iterrows():
            # Get the href value from the "href" column
            href = row["href"]
            self.load_url(href)
            self.df_store.row_index = index
            self.viewFullNewsArticle()

    def selenium_scrapper(self, html_element):
        max_time_to_wait_html_element = 1.5
        skipScrollingDown = True
        self.initDB('postgres', "financial_news", "cryptostocks", "postgres", PostgresSQL_table_queries.HISTORICAL_FINANCIAL_NEWS_TABLE_QUERY)
        try:
            WebDriverWait(self.driver,max_time_to_wait_html_element).until(EC.presence_of_element_located((By.TAG_NAME, "body")))
            try:
                for topic in self.topics:
                    print(f'Topic: {topic}')
                    target_url = f"https://finance.yahoo.com/topic/{topic}/"
                    self.load_url(target_url)
                    print("driver.current_url != target_url: ", self.driver.current_url != target_url)
                    while self.driver.current_url != target_url:
                        self.driver.get(target_url)
                        time.sleep(1) 
                    if skipScrollingDown == False:
                        self.isAtBottom()
                    self.selectUnorderList()
                    self.printDataframe()
                    self.retrieveFullNewsArticle()
                    self.storeToDatabase()
                    print("scraping data task finished")
                    print("====================================================================")
                print("**All book data was scraped**")
            except NoSuchElementException as nse:
                print(nse)
                print("-----")
                print(str(nse))
                print("-----")
                print(nse.args)
                print("=====")
        except Exception as e:
            print(e)
            print("-----")
            print(str(e))
            print("-----")
            print(e.args)

        except TimeoutException as toe:
            print(toe)
            print("-----")
            print(str(toe))
            print("-----")
            print(toe.args)
        finally:
            '''
            if(DEBUG):
                delete_table("historical", conn)
            '''
            self.db_conn.close_connection()
        
    def setTestDataForFullNewsContent(self):
        data = {
            "id": self.generate_random_id(),
            "category": "Test category",
            "source": "Test source",
            "headline": "Test headline",
            "href": "https://finance.yahoo.com/news/microstrategy-saylor-reaps-stock-windfall-120633982.html",
            "summary": "Test summary",
            "content": pd.NA,
            "datetime": pd.NA
        }
        self.df_store.create_data_frame
        self.df_store.update_data_frame(data)
        
    def test_fullNewContent(self):
        # Initialize an empty list to store extracted data
        storeToDB = False
        print("Corso")
        try: 
            self.setTestDataForFullNewsContent()
            self.retrieveFullNewsArticle()
            if storeToDB == True:
                self.storeToDatabase()
            #last_five_rows = df.tail(3)
            print("====================================================================")
            print("scraping data task finished")
            print("====================================================================")
            print("**All book data was scraped**")
        except NoSuchElementException as nse:
            print(nse)
            print("-----")
            print(str(nse))
            print("-----")
            print(nse.args)
            print("=====")
        except Exception as e:
            print(e)
            print("-----")
            print(str(e))
            print("-----")
            print(e.args)
        except TimeoutException as toe:
            print(toe)
            print("-----")
            print(str(toe))
            print("-----")
            print(toe.args)
        finally:
            if(DELETE_TABLE):
                self.db_conn.delete_table()
            self.db_conn.close_connection()
 
'''
 StocksScrapper class for srapping raw text data from Yahoo Finance
'''
class StocksScrapper(Scrapper):
    """Stock/historical data scraper using centralized selectors and fallbacks."""

    def __init__(self, debug=False, keepBrowserOpen=False, topics=[]):
        super().__init__(debug, keepBrowserOpen, topics)
        self.print_book = False
        self.debugDB = False
    
    def get_available_books(self):
        api = ApiModel.Api(timeout=5)
        avb_books = api.available_books()
        if self.print_book == True:
            print(f"Total Available Books: {len(avb_books.books)}")
            print(f"Available Books: {avb_books.books}")
        return avb_books

    def replace_underscores_with_hyphens(self, pairs):
        return [pair.replace('_', '-') for pair in pairs]
   
    def filter_books(self, avb_books):
        replace_underscores = True
        usd_books = [book for book in avb_books.books if 'mxn' not in book]
        usd_books = [book for book in usd_books if 'brl' not in book]
        usd_books = [book for book in usd_books if 'cop' not in book]
        usd_books = [book for book in usd_books if 'ars' not in book]
        if replace_underscores:
            usd_books = self.replace_underscores_with_hyphens(usd_books)
        print(f"Total USD Available Books: {len(usd_books)}")
        print(f"USD Available Books: {usd_books}")
        return usd_books

    def from_book(self, book, books):
        cum = []
        start = False
        for usd_book in books:
            if usd_book == book:
                start = True
            if start:
                cum.append(usd_book)
        print(f"From chosen USD Available Book: {cum}")
        return cum

    def save_unavailable_book(self, book_name):
        try:
            current_directory = os.getcwd()
            unavailable_books_file = os.path.join(current_directory, "unavailable_books.csv")

            file_exists = os.path.isfile(unavailable_books_file)
            with open(unavailable_books_file, "a", newline="") as csvfile:
                writer = csv.writer(csvfile)
                if not file_exists:
                    writer.writerow(["book"])  # Add header if the file is newly created
                writer.writerow([book_name])
            print(f"Book '{book_name}' added to unavailable_books.csv")
        except Exception as e:
            print(f"Error while saving book '{book_name}' to CSV: {e}")
    
    def get_dynamic_url(self, ticker, period1=1410825600, period2=1690675200, interval="1d",adjclose="true"):
        return f'https://finance.yahoo.com/quote/{ticker.upper()}/history?period1={period1}&period2={period2}&interval={interval}&filter=history&frequency={interval}&includeAdjustedClose={adjclose}'

    def scroll_to_bottom(self):
        self.driver.execute_script("window.scrollTo(0, document.body.scrollHeight)")


    def check_tab_header(self):
        element = find_element_with_fallbacks(
            self.driver,
            YahooFinanceStockSelectors.get_quote_nav_selectors(),
        )
        if element is not None:
            return True
        print("financial header or historical data tab does not exist")
        return False

    def check_html_el_exist(self, xpath):
        wait = WebDriverWait(self.driver, 3.0)
        try:
            wait.until(EC.presence_of_element_located((By.XPATH, xpath)))
            return True
        except NoSuchElementException:
            print("Element does not exist")
            return False

    def nomatchresult(self, book):
        try:
            if self.driver.current_url == f"https://finance.yahoo.com/lookup?s={book.upper()}":
                print(f"no data was found for {book.upper()}")
                return True
            no_results_el = find_element_with_fallbacks(
                self.driver,
                YahooFinanceStockSelectors.get_no_results_selectors(),
            )
            if no_results_el is not None:
                print(f"no data was found for {book.upper()}")
                return True
        except Exception as nse:
            print(f"{book.upper()} book was found!")
        return False

    def lookup_ticker(self, ticker):
        reject_el = find_element_with_fallbacks(
            self.driver,
            YahooFinanceStockSelectors.get_search_input_reject_selectors(),
        )
        if reject_el is not None:
            action = ActionChains(self.driver)
            action.click(on_element=reject_el)
            action.perform()
            time.sleep(5)
        SearchBar = self.driver.find_element(By.ID, "yfin-usr-qry")
        SearchBar.send_keys(ticker.upper())
        SearchBar.send_keys(Keys.ENTER)

    def select_historical_li(self):
        li_historical_a = find_element_with_fallbacks(
            self.driver,
            YahooFinanceStockSelectors.get_historical_tab_selectors(),
        )
        if li_historical_a is None:
            print("error on select_historical_li(): historical tab link not found with any selector")
            return
        action = ActionChains(self.driver)
        action.click(on_element=li_historical_a)
        action.perform()
        time.sleep(3)

    def disable_ad(self): 
        wait = WebDriverWait(self.driver, 3.0)
        try:
            ad_element = '//*[@id="Col1-0-Ad-Proxy"]'
            wait.until(EC.presence_of_element_located((By.XPATH, ad_element)))
            self.driver.execute_script("arguments[0].style.display = 'none';", ad_element)
        except Exception as e:
            print("ad element was not found")

    def historical_stock_search_selector(self):
        print("selecting historical dropdown menu")
        wait = WebDriverWait(self.driver, 3.0)
        for sel in YahooFinanceStockSelectors.get_historical_menu_selectors():
            try:
                wait.until(EC.presence_of_element_located((By.XPATH, sel)))
                return sel
            except Exception:
                continue
        print("historical menu container not found with any selector")
        self.printInnerHTML("/html/body/div[1]/main/section/section/section/article/")
        return None

    def select_historical(self, time_period, freq):
        print("Assessing historical stock prices table data ...", end='', flush=True)
        wait = WebDriverWait(self.driver, 3.0)
        hs_se = self.historical_stock_search_selector()
        if hs_se is None:
            print("Task aborted: no historical menu container")
            return
        hs_se_button = self.driver.find_element(By.XPATH, f"{hs_se}/button")
        hs_se_button.click()

        try:
            hs_period_dropdown_div = ''
            if time_period == '1d':
                hs_period_dropdown_div = self.driver.find_element(By.XPATH, f"{hs_se}/div/div/div[2]/section/div[1]/button[1]")
                hs_period_dropdown_div.click()
            elif time_period == '5d':
                hs_period_dropdown_div = self.driver.find_element(By.XPATH, f"{hs_se}/div/div/div[2]/section/div[1]/button[2]")
                hs_period_dropdown_div.click()
            elif time_period == '1y':
                hs_period_dropdown_div = self.driver.find_element(By.XPATH, f"{hs_se}/div/div/div[2]/section/div[1]/button[6]")
                hs_period_dropdown_div.click()
        except Exception as e:
            print("Error on select_historical(): ", e)
            print("====================================================================")
            print("Printing inner HTML")
            print("====================================================================")
            self.printInnerHTML(hs_se)

        table_found = False
        for table_sel in YahooFinanceStockSelectors.get_table_selectors():
            try:
                wait.until(EC.presence_of_element_located((By.XPATH, table_sel)))
                table_found = True
                break
            except Exception:
                continue
        if not table_found:
            print("Historical prices table not found with any selector")
        print("Task finished")
        
    def startScrapping(self):
        REFERENCE = 'https://finance.yahoo.com'
        Header = ["reference", "book", "date", "open", "high", "low", "close", "adj_close", "volume"]
        n = len(Header)
        Debug = False
        time_period = '1d'
        frequency = 'daily'
        show_row_data = True
        from_book = ''
        avb_books = self.get_available_books()
        usd_books = self.filter_books(avb_books)
        self.initDB('postgres', "historical", "cryptostocks", "postgres", PostgresSQL_table_queries.HISTORICAL_CRYPTO_STOCKS_TABLE_QUERY)
        if (len(from_book) > 0):
            usd_books = self.from_book(from_book, usd_books)

        try:
            WebDriverWait(self.driver,5).until(EC.presence_of_element_located((By.TAG_NAME, "body")))
            try:
                for book in usd_books:
                    print(f'Book: {book}')
                    target_url = f"https://finance.yahoo.com/quote/{book.upper()}/history" # f"https://finance.yahoo.com/quote/{book.upper()}/history?p={book.upper()}"
                    print(target_url)
                    self.driver.get(target_url)

                    if(self.nomatchresult(book)):
                        print("skipping to next ticket")
                        # save_unavailable_book(book)
                        print("====================================================================")
                        continue

                    # self.select_historical(time_period, frequency)
                    # time.sleep(3)
                    #self.isAtBottom()

                    table, saved_dom_path = find_element_with_fallbacks_or_save_dom(
                        self.driver,
                        YahooFinanceStockSelectors.get_table_body_selectors(),
                        url=target_url,
                        data_folder="data",
                    )
                    if table is None:
                        if saved_dom_path:
                            print(f"Table body not found; DOM saved to {saved_dom_path} for analysis")
                        else:
                            print("Table body not found with any selector")
                        print("====================================================================")
                        continue
                    rows = table.find_elements(By.TAG_NAME, "tr")
                    max_row_idx = 7 if time_period == '1d' else len(rows) - 1
                    max_stale_reloads = 2
                    stale_reload_attempts = 0

                    print("Scraping raw stock prices data task started")
                    idx = 0
                    while idx < len(rows):
                        if time_period == '1d' and idx > max_row_idx:
                            break

                        row_data = self.extract_row_cells(rows[idx])
                        parsed_row = self.parse_row_data(row_data)

                        if parsed_row is None:
                            if stale_reload_attempts < max_stale_reloads:
                                stale_reload_attempts += 1
                                print(f"Stale/parse error at row {idx}; reloading before save...")
                                table = self.reload_book_table(target_url)
                                if table is None:
                                    print("Reload failed; stopping scrape for this book.")
                                    break
                                rows = table.find_elements(By.TAG_NAME, "tr")
                                continue
                            print("skipping row after reload attempts exhausted")
                            idx += 1
                            continue

                        stale_reload_attempts = 0
                        parsed_row.insert(0, book)
                        parsed_row.insert(0, REFERENCE)
                        try:
                            if show_row_data:
                                print("test: ", parsed_row)
                            self.db_conn.save_to_postgres(parsed_row, Header)
                        except Exception as e:
                            print(f"error while saving to postgres: {e}")
                        idx += 1
                    #df = pd.concat([df, df_book], ignore_index=True)
                    #num_rows, num_columns = df.shape
                    #last_five_rows = df.tail(3)
                    print("Scraping raw stock prices data task finished")
                    print("====================================================================")
                print("**All book data was scraped**")
            except NoSuchElementException as nse:
                print(nse)
                print("-----")
                print(str(nse))
                print("-----")
                print(nse.args)
                print("=====")
        except TimeoutException as toe:
            print(toe)
            print("-----")
            print(str(toe))
            print("-----")
            print(toe.args)
        finally:
            if self.debugDB:
                self.db_conn.delete_table("historical")
            if self.db_conn is not None:
                self.db_conn.close_connection()
        if (self.keepBrowserOpen == False):
            self.driver.close()