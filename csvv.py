import pandas as pd

# Define your two file paths
file1_path = r'afternic_dataset.csv'
file2_path = r'domains_02-18-2026'  # Added .csv extension (assuming this is needed)

# Read both files (first 100 rows each for speed)
df1 = pd.read_csv(file1_path, nrows=100)
df2 = pd.read_csv(file2_path, nrows=100)

# Preview both
print("File 1 (afternic_dataset):")
print(df1.head())
print("\nFile 2 (domains):")
print(df2.head())

print(f"\nShapes: df1={df1.shape}, df2={df2.shape}")

# Combine the two DataFrames vertically (stack rows)
combined_df = pd.concat([df1, df2], ignore_index=True)

print(f"\nCombined DataFrame shape: {combined_df.shape}")
print("\nCombined DataFrame preview:")
print(combined_df.head())

# Save the combined DataFrame to a new CSV file
output_path = r'D:\OJT PROJECTS\combined_dataset.csv'
combined_df.to_csv(output_path, index=False)
print(f"\nCombined file saved to: {output_path}")
