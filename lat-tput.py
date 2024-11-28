import matplotlib.pyplot as plt
import glob

# Step 1: Parse "results.txt"
clientCount = []
latAvg = []
latP50 = []
latP90 = []
latP99 = []
throughput = []

# Read in result.txt generated from Task 2
result_files = glob.glob("result.txt")
if result_files:
    with open(result_files[0], 'r') as f:
        lines = f.readlines()
        # Skip the header and separator lines
        for line in lines[4:]:
            parts = line.split()
            if len(parts) == 6:
                clientCount.append(int(parts[0]))
                latAvg.append(float(parts[1]))
                latP50.append(float(parts[2]))
                latP90.append(float(parts[3]))
                latP99.append(float(parts[4]))
                throughput.append(float(parts[5]))

# Step 2: Plot the parsed data
plt.figure(figsize=(10, 6))

# Plotting latency vs throughput
plt.scatter(throughput, latAvg, label='latAvg', color='blue')
plt.scatter(throughput, latP50, label='latP50', color='green')
plt.scatter(throughput, latP90, label='latP90', color='orange')
plt.scatter(throughput, latP99, label='latP99', color='red')

plt.plot(throughput, latAvg, label='latAvg', color='blue')
plt.plot(throughput, latP50, label='latP50', color='green')
plt.plot(throughput, latP90, label='latP90', color='orange')
plt.plot(throughput, latP99, label='latP99', color='red')


plt.xlabel('Throughput (ops/sec)')
plt.ylabel('Latency (microseconds)')
plt.title('Latency vs Throughput')
plt.legend()
plt.grid(True)
plt.savefig('latency_vs_throughput.png')
# Show plot
plt.show()
