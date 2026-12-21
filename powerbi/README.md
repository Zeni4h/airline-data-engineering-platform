# Power BI Direct Lake Analytics

This folder holds the Power BI Project (`.pbip`) artifacts, DAX measure documentation, and dashboard screenshots exported from Microsoft Fabric.

## Planned Dashboard Pages (Step 5)

1. **Executive Operations Overview:** Total Flights, On-Time Performance (OTP %), Avg Arrival Delay, Cancellation Rate, Diversion Rate, Monthly Trend.
2. **Airline & Delay Cause Breakdown:** Delay stacked by cause (`Carrier`, `Weather`, `NAS`, `Security`, `Late Aircraft`), Carrier Performance Matrix, Top Worst/Best Routes.
3. **Airport, Weather Impact & Live Airspace:** Origin vs. Destination delay comparison (using role-playing `gold_dim_airport` + `USERELATIONSHIP`), Severe Weather vs. Non-Severe Weather Delay KPI, and Live OpenSky Airspace Map.
