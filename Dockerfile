FROM python:3.12-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1
ENV HOST=0.0.0.0
ENV PORT=8766

COPY radar_server.py multi_liq.py us_stock_monitor.py radar.html tradfi.html okx_sl.py kkgun3_eth_bot.py ./

EXPOSE 8766
CMD ["python3", "radar_server.py"]
