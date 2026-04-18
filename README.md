# Thread Pool in C++

## Features
- Fixed-size thread pool
- Task queue with synchronization
- Concurrent task execution

## Concepts Used
- Multithreading
- Mutex & Condition Variables
- Producer-Consumer Pattern

## How it Works
Worker threads wait for tasks. When a task is submitted, one thread wakes up and executes it.

## Run
g++ main.cpp -pthread
./a.out
