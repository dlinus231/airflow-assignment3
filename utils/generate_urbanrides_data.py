import csv
import random
import os

# Configuration
ROWS_PER_FILE = 100000  # Generates ~10MB per file
DATES = [
    '2024-01-01',
    '2024-01-02',
    '2024-01-03',
    '2024-01-04'
]

def generate_trip_data(date, rows):
    data = []
    for i in range(rows):
        trip_id = random.randint(1000000, 9999999)
        pickup_loc = random.randint(1, 265)
        dropoff_loc = random.randint(1, 265)

        # Logic to ensure positive distance (unless you want to inject errors)
        trip_distance = round(random.uniform(0.5, 25.0), 2)

        # Simple fare calculation logic
        base_fare = 2.50
        fare_amount = round(base_fare + (trip_distance * 2.5) + random.uniform(0, 5), 2)

        data.append([trip_id, date, pickup_loc, dropoff_loc, trip_distance, fare_amount])
    return data

def main():
    print(f"Generating {len(DATES)} files with {ROWS_PER_FILE} rows each...")

    for date in DATES:
        filename = f"trips_{date.replace('-', '_')}.csv"
        print(f"Writing {filename}...")

        header = ['trip_id', 'trip_date', 'pickup_location_id', 'dropoff_location_id', 'trip_distance', 'fare_amount']
        rows = generate_trip_data(date, ROWS_PER_FILE)

        with open(filename, 'w', newline='') as f:
            writer = csv.writer(f)
            writer.writerow(header)
            writer.writerows(rows)

    print("Done! Upload these CSV files to your Snowflake Stage or S3 bucket.")

if __name__ == "__main__":
    main()
