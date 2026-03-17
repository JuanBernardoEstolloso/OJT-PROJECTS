import csv

FILE_AFTERNIC = 'afternic_dataset.csv'

with open(FILE_AFTERNIC, 'r', encoding='utf-8') as f:
    reader = csv.reader(f)
    row_count = sum(1 for row in reader)

print("Total rows:", row_count)