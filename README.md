PyBRAND - Python Node Framework for BRAND

Overview

PyBRAND provides a clean, high-level interface for creating distributed processing nodes in the BRAND framework. It handles all the complex Redis communication, data serialization, and lifecycle management so you can focus on your core processing logic.

What It Does

The BRANDNode base class gives you everything you need to:
- Connect to Redis automatically with command-line arguments
- Manage data streams with automatic duplicate prevention
- Handle data types with built-in encoding/decoding
- Process real-time data with precision timing support
- Manage node lifecycle with proper startup/shutdown handling

How It Works

When you inherit from BRANDNode, your node automatically:
- Connects to Redis databases (realtime + persistent)
- Loads configuration parameters from Redis
- Sets up stream tracking and data type management
- Provides a clean interface for reading/writing data
- Handles errors gracefully with Redis logging

Key Features
- Automatic Redis Integration
- Command-line argument parsing (-n nickname, -i host, -p port)
- Dual database connections (streams + persistent storage)
Automatic connection error handling
Smart Data Management
Stream tracking: Never read the same data twice
Type safety: Automatic data type validation and conversion
Caching: Built-in performance optimization for data types
Flexible encoding: Support for numpy arrays, structs, JSON, and more
Real-time Processing
Precision timing: High-accuracy timestamp support
Stream processing: Efficient Redis stream operations
Error resilience: Automatic error logging and recovery
from PyBRAND import BRANDNode

class MyNode(BRANDNode):
    def work(self):
        # Read latest data from a stream
        data = self.read_latest("input_stream")
        if data:
            # Process the data
            result = self.process_data(data)
            # Write to output stream
            self.realtime_database.xadd("output_stream", {"result": result})

if __name__ == "__main__":
    MyNode().run()

Usage Example
Architecture Benefits
Separation of concerns: Core logic separated from infrastructure
Testability: Core functions can be unit tested independently
Reusability: Functions work outside the node context
Maintainability: Clean, focused code organization
Getting Started
Inherit from BRANDNode
Override the work() method with your processing logic
Use the built-in methods for data I/O
Run with proper command-line arguments
The framework handles all the complexity of distributed computing, so you can focus on what matters: your data processing logic.