# Snowpipe Streaming SDK Example

This repository contains examples demonstrating how to use the Snowpipe Streaming SDK to ingest data into Snowflake in real-time.

## Overview

The Snowpipe Streaming SDK enables applications to stream data directly into Snowflake tables with low latency and high throughput. This repository provides practical examples to help you get started with the SDK quickly.

Each language provides two self-contained quickstarts using `profile.json`:

- **Elastic channel:** ten appends tracked with success/error callbacks, durable acknowledgements, and cleanup.
- **Named channel:** ten appends with offsets, a final commit wait, and channel status.

The SDK handles transport batching and retries. These examples demonstrate first ingestion,
not durable source recovery. See each language README for setup and delivery semantics.

## Choosing SDK vs. REST

- **SDK (Java, Python, Node.js, C++)** — recommended for most applications. Higher throughput and simpler error handling than calling the REST API directly.
- **REST API** — use for lightweight, language-agnostic, or infrastructure-constrained integrations where adding the SDK isn't practical.

## Examples

This repository contains complete, runnable examples in multiple languages:

### [Java Example](./java-example)
A complete Maven project demonstrating the Snowpipe Streaming SDK in Java. Includes:
- Elastic and named channel quickstarts
- Maven build configuration with all required dependencies
- Full example code with proper error handling
- Comprehensive setup instructions
- Sample configuration files
- **[Monitoring & Abort](./java-example/monitoring)** — Monitor channel status, track offset lag, inject errors, and abort on error increase

### [Python Example](./python-example)
A complete Python project demonstrating the Snowpipe Streaming SDK in Python. Includes:
- Elastic and named channel quickstarts
- Requirements file with all necessary packages
- Clean, well-documented example code
- Setup instructions with virtual environment
- Sample configuration files
- **[Monitoring & Abort](./python-example/monitoring)** — Monitor channel status, track offset lag, inject errors, abort on error increase, and optional live matplotlib plotting

### [Node.js Example](./nodejs-example)
A complete Node.js project demonstrating the Snowpipe Streaming SDK in Node.js. Includes:
- Elastic and named channel quickstarts
- npm package configuration with all required dependencies
- Clean, well-documented example code
- Setup instructions
- Sample configuration files

### [C++ Example](./cpp-example)
A CMake project demonstrating the Snowpipe Streaming SDK in C++. Includes:
- Elastic and named channel quickstarts
- CMake build configuration that links against the unpacked SDK package
- Setup instructions, including artifact validation
- Sample configuration files

### [REST Examples](./python-rest-example)

Use direct REST when the SDK is not suitable. The Python quickstart uses profile-based
key-pair authentication, sequential gzip batches capped at 1 MB compressed, and bounded
retries. Walkthrough comments explain the flow. Source retention and crash recovery
remain application responsibilities.

### [Monitoring Dashboard](./monitoring)
A single-file Streamlit example for Snowpipe Streaming event-table telemetry. Upload the app and dependency file to a container-runtime Streamlit app; see the README for setup and required access.

### [Demos](./demos)
End-to-end, presentable demos. Includes:
- **[Elastic Fleet](./demos/elastic-fleet-demo)** — 250 independent Python SDK clients streaming into one table through Elastic channels, with a live Snowflake App Runtime dashboard and a presenter runbook

## Getting Started

1. Choose your preferred language (Java, Python, Node.js, or C++)
2. Navigate to the respective example directory
3. Follow the README instructions in that directory to:
   - Set up your Snowflake table and pipe
   - Configure authentication
   - Install dependencies
   - Run the example

## Important Notes

**SDK version**: All examples require `snowpipe-streaming` **1.8.0** or later. The version numbers in the dependency files (`pom.xml`, `package.json`, `requirements.txt`) reflect the minimum tested version. Pin to the latest published SDK version in production deployments.

## License

This project is licensed under the CC BY 4.0 license.
