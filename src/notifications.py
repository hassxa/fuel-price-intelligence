import os
import time
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from zoneinfo import ZoneInfo

import boto3


# --------------------------------------------------
# 1. AWS configuration
# --------------------------------------------------

REGION = "eu-south-2"
DATABASE = "fuel_price_intelligence"
RANKING_TABLE = "gold_cheapest_stations"
TRENDS_TABLE = "gold_fuel_price_trends"
ATHENA_RESULTS = "s3://fuel-price-intelligence-athena-results/"
SNS_TOPIC_ARN = os.getenv("SNS_TOPIC_ARN")

athena = boto3.client("athena", region_name=REGION)
sns = boto3.client("sns", region_name=REGION)


# --------------------------------------------------
# 2. Run Athena queries
# --------------------------------------------------

def execute_query(sql):
    response = athena.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": DATABASE},
        ResultConfiguration={"OutputLocation": ATHENA_RESULTS},
    )
    query_id = response["QueryExecutionId"]
    print(f"Athena query started: {query_id}")

    for _ in range(60):
        execution = athena.get_query_execution(QueryExecutionId=query_id)
        status_info = execution["QueryExecution"]["Status"]
        status = status_info["State"]

        if status == "SUCCEEDED":
            break
        if status in ("FAILED", "CANCELLED"):
            raise RuntimeError(
                f"Athena query {status}: "
                f"{status_info.get('StateChangeReason', 'Unknown error')}"
            )
        time.sleep(2)
    else:
        raise TimeoutError(f"Athena query timed out: {query_id}")

    # The first result row contains column names, not data.
    result = athena.get_query_results(QueryExecutionId=query_id)
    columns = [
        col["Name"] for col in result["ResultSet"]["ResultSetMetadata"]["ColumnInfo"]
    ]
    rows = result["ResultSet"]["Rows"][1:]

    # Queries in this Lambda return 3 or 1 rows, so no pagination is needed.
    parsed = []
    for row in rows:
        values = [cell.get("VarCharValue") for cell in row["Data"]]
        parsed.append(dict(zip(columns, values)))
    return parsed


# --------------------------------------------------
# 3. SQL queries (Málaga city only)
# --------------------------------------------------

def date_partition(processing_date):
    return (
        f"year = '{processing_date:%Y}' "
        f"AND month = '{processing_date:%m}' "
        f"AND day = '{processing_date:%d}'"
    )


def build_ranking_query(fuel_type, processing_date):
    if fuel_type not in ("gasoline_95_e5", "diesel_a"):
        raise ValueError("Invalid fuel type")

    return f"""
        SELECT ranking, brand, address, price
        FROM {DATABASE}.{RANKING_TABLE}
        WHERE {date_partition(processing_date)}
          AND UPPER(TRIM(geographic_level)) = 'MUNICIPALITY'
          AND UPPER(TRIM(province)) = 'MÁLAGA'
          AND UPPER(TRIM(municipality)) = 'MÁLAGA'
          AND LOWER(TRIM(fuel_type)) = '{fuel_type}'
          AND ranking <= 3
        ORDER BY ranking ASC
    """


def build_trends_query(processing_date):
    return f"""
        SELECT
            gasoline_95_e5_avg,
            gasoline_95_e5_count,
            gasoline_95_e5_previous_day_avg,
            gasoline_95_e5_rolling_7d_avg,
            diesel_a_avg,
            diesel_a_count,
            diesel_a_previous_day_avg,
            diesel_a_rolling_7d_avg
        FROM {DATABASE}.{TRENDS_TABLE}
        WHERE {date_partition(processing_date)}
          AND UPPER(TRIM(geographic_level)) = 'MUNICIPALITY'
          AND UPPER(TRIM(province)) = 'MÁLAGA'
          AND UPPER(TRIM(municipality)) = 'MÁLAGA'
        LIMIT 1
    """


# --------------------------------------------------
# 4. Format the email
# --------------------------------------------------

def number(value):
    if value is None or value == "":
        return None
    try:
        return Decimal(str(value))
    except InvalidOperation:
        return None


def money(value):
    amount = number(value)
    if amount is None:
        return "No disponible"
    return f"{amount:.3f}".replace(".", ",") + " €/L"


def format_ranking(rows):
    if not rows:
        return "No hay estaciones disponibles para esta fecha."

    lines = []
    for index, row in enumerate(rows, start=1):
        brand = (row.get("brand") or "Sin marca").strip()
        address = (row.get("address") or "Dirección no disponible").strip()
        lines.append(
            f"{index}. {brand} — {money(row.get('price'))}\n"
            f"   📍 {address}"
        )
    return "\n".join(lines)


def format_trend(label, prefix, trend):
    current = number(trend.get(f"{prefix}_avg"))
    previous = number(trend.get(f"{prefix}_previous_day_avg"))
    rolling = number(trend.get(f"{prefix}_rolling_7d_avg"))
    stations = trend.get(f"{prefix}_count")

    lines = [f"{label}", f"  Precio medio: {money(current)}"]
    if stations is not None:
        lines.append(f"  Estaciones con precio: {stations}")

    if current is None or previous is None or previous <= 0:
        lines.append("  Cambio frente a ayer: sin histórico suficiente")
    else:
        change = current - previous
        percentage = change / previous * Decimal("100")
        if change > 0:
            icon, state = "🔴", "Sube"
        elif change < 0:
            icon, state = "🟢", "Baja"
        else:
            icon, state = "⚪", "Sin cambios"
        amount = f"{abs(change):.3f}".replace(".", ",")
        percent = f"{abs(percentage):.2f}".replace(".", ",")
        lines.append(f"  {icon} {state}: {amount} €/L ({percent} %) frente a ayer")

    if rolling is None:
        lines.append("  Media móvil 7 días: sin datos suficientes")
    else:
        lines.append(f"  Media móvil 7 días: {money(rolling)}")

    return "\n".join(lines)


def build_message(processing_date, gasoline_rows, diesel_rows, trend):
    return f"""⛽ FUEL PRICE INTELLIGENCE
━━━━━━━━━━━━━━━━━━━━━━━━━━━━
📅 {processing_date:%d/%m/%Y}  |  📍 Málaga capital

🏆 LAS GASOLINERAS MÁS BARATAS
━━━━━━━━━━━━━━━━━━━━━━━━━━━━

⛽ GASOLINA 95 E5 · TOP 3
{format_ranking(gasoline_rows)}

🚗 DIÉSEL A · TOP 3
{format_ranking(diesel_rows)}

📊 EVOLUCIÓN DE PRECIOS
━━━━━━━━━━━━━━━━━━━━━━━━━━━━
{format_trend('⛽ GASOLINA 95 E5', 'gasoline_95_e5', trend)}

{format_trend('🚗 DIÉSEL A', 'diesel_a', trend)}

ℹ️ SOBRE ESTE INFORME
━━━━━━━━━━━━━━━━━━━━━━━━━━━━
• Rankings de estaciones de Málaga capital.
• Precios expresados en euros por litro.
• Medias calculadas sobre estaciones con precio disponible.
• El cambio diario compara el precio medio con el día anterior.
• La media móvil resume los últimos días disponibles.

Fuente: Ministerio para la Transición Ecológica.
Datos procesados con AWS · Fuel Price Intelligence
"""


# --------------------------------------------------
# 5. Lambda handler
# --------------------------------------------------

def lambda_handler(event, context):
    event = event or {}

    if event.get("processing_date"):
        processing_date = date.fromisoformat(event["processing_date"])
    else:
        processing_date = (
            datetime.now(ZoneInfo("Europe/Madrid")) - timedelta(days=1)
        ).date()

    print(f"Notification date: {processing_date}")

    gasoline_rows = execute_query(
        build_ranking_query("gasoline_95_e5", processing_date)
    )
    diesel_rows = execute_query(
        build_ranking_query("diesel_a", processing_date)
    )
    trend_rows = execute_query(build_trends_query(processing_date))
    trend = trend_rows[0] if trend_rows else {}

    message = build_message(processing_date, gasoline_rows, diesel_rows, trend)
    print(message)

    if event.get("dry_run", False):
        print("Dry run: notification not sent")
    else:
        if not SNS_TOPIC_ARN:
            raise ValueError("SNS_TOPIC_ARN environment variable is missing")

        response = sns.publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject="Fuel Price Intelligence - Malaga",
            Message=message,
        )
        print(f"SNS notification sent: {response['MessageId']}")

    return {"statusCode": 200, "body": message}


if __name__ == "__main__":
    lambda_handler({"dry_run": True}, None)
