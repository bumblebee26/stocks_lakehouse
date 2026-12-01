# Shared, non-secret settings for the aws stack. Committed to git so local runs
# and CI/CD apply the same values. (*.auto.tfvars loads automatically and takes
# precedence over terraform.tfvars.) Put secrets in SSM or GitHub secrets, never here.

schedules_enabled = false # 1 Dec 2026: every schedule paused (wind-down). Was: NSE + Massive daily fetches
fred_enabled      = true  # FRED global markets, 06:00 IST Tue-Sat
news_enabled      = true  # NSE company news every 30 min, 08:00-19:30 IST Mon-Fri
