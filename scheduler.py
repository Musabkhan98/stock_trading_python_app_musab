import schedule 
import time
from script import run_stock_job

from datetime import datetime 

#Basic job to test the scheduler
def basic_job():
    print(f"Job Started at {datetime.now()}")

#Run every minute 
schedule.every().day.at("09:00").do(basic_job)
#Run every day at 9:00. This is based on your local time. On cloud server it will be based on the server's time.

#Run the stock job every minute
schedule.every(1).minute.do(run_stock_job) 

#Run the scheduler
while True:
    schedule.run_pending()#run the pending jobs
    time.sleep(1)  #sleep for 1 second


#Closing the laptop, will stop the scheduler. 
# using scheduler in python is not recommended for production. 
# Need to run as long as laptop has power. 
# can do this using crontab 

