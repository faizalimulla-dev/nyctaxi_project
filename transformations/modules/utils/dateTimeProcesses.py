from datetime import date
from dateutil.relativedelta import relativedelta

def getCurrMonthsAgo(monthsAgo: int):
    targetMonthsAgo = date.today() - relativedelta(months=monthsAgo)
    return targetMonthsAgo.strftime('%Y-%m')

def getCurrMonthsAgoNthDate(monthsAgo: int, dayNumber: int):
    targetMonthsAgo = date.today() - relativedelta(months=monthsAgo)
    return targetMonthsAgo.replace(day=dayNumber)