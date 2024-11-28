import matplotlib.pyplot as plt

def read_data(filename):
    clientCount = []
    latAvg = []
    latP50 = []
    latP90 = []
    latP99 = []
    throughput = []
    with open(filename, 'r') as f:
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
    return {
        'clientCount': clientCount,
        'latAvg': latAvg,
        'latP50': latP50,
        'latP90': latP90,
        'latP99': latP99,
        'throughput': throughput
    }

# Read data from the three result files
data_3_nodes = read_data('result.txt')
data_5_nodes = read_data('result_5.txt')
data_11_nodes = read_data('result_11.txt')

latency_metrics = ['latAvg', 'latP50', 'latP90', 'latP99']
titles = {
    'latAvg': 'Average Latency',
    'latP50': 'P50 Latency',
    'latP90': 'P90 Latency',
    'latP99': 'P99 Latency'
}

datasets = {
    '3 nodes': data_3_nodes,
    '5 nodes': data_5_nodes,
    '11 nodes': data_11_nodes
}

colors = ['blue', 'green', 'red']

# Generate 4 graphs, one for each latency metric
for metric in latency_metrics:
    plt.figure(figsize=(10, 6))
    for (label, data), color in zip(datasets.items(), colors):
        plt.scatter(data['throughput'], data[metric], label=f'{label}', color=color)
        plt.plot(data['throughput'], data[metric], color=color)
    plt.xlabel('Throughput (ops/sec)')
    plt.ylabel('Latency (microseconds)')
    plt.title(f'{titles[metric]} vs Throughput')
    plt.legend()
    plt.grid(True)
    plt.savefig(f'{metric}_vs_throughput.png')
    plt.show()