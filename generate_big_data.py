"""
Generates a larger employee dataset (500,000 rows) — big enough that
you'll actually feel WHY Spark exists, vs. your earlier 500-row CSV
where Pandas was perfectly fine.

Run: python generate_big_data.py
Creates: big_employees.csv
"""

import random
import csv

random.seed(42)
departments = ["Sales", "Engineering", "HR", "Marketing", "Support"]

print("Generating 500,000 rows... (takes a few seconds)")

with open("big_employees.csv", "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow(["age", "department", "years_experience", "satisfaction_score", "salary", "left_company"])

    for i in range(500_000):
        age = random.randint(22, 60)
        department = random.choice(departments)
        years_experience = round(random.uniform(0, min(age - 21, 35)), 1)
        satisfaction_score = round(random.uniform(1, 10), 1)
        salary = round(30000 + years_experience * 2500 + random.uniform(-5000, 5000), 0)

        leave_probability = 0.05
        if satisfaction_score < 4:
            leave_probability += 0.35
        if salary < 40000:
            leave_probability += 0.20

        left_company = "Yes" if random.random() < leave_probability else "No"

        writer.writerow([age, department, years_experience, satisfaction_score, salary, left_company])

        if (i + 1) % 100_000 == 0:
            print(f"  ...{i + 1:,} rows written")

print("Done: big_employees.csv")