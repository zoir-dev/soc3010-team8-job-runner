# SOC 3010 Term Project - Job Runner

Team number: **8**

Team leader: **Iskandarov Baxtiyor** (U2110313)

| Component | Owner |
|---|---|
| Protocol and client | Gulomjonov Samandarxon (U2410086) |
| Scheduler and policy | Iskandarov Baxtiyor (U2110313) |
| Worker and limits | Isomov Dilshod (U2410098) |
| Durability and recovery | Abduvohidov Zoyirjon (U2110089) |
| Operations and report (with testing and load) | Abduvohidov Zoyirjon (U2110089) |

## Build

    make

## Run

    ./server 5000 [fifo|sjf|prio]
    ./worker <server-ip> 5000 [K]
    ./client <server-ip> 5000 submit "echo hello" 10 [priority]
    ./client <server-ip> 5000 status T8-1
    ./client <server-ip> 5000 cancel T8-1
    ./client <server-ip> 5000 fetch T8-1

The default policy is priority with aging: a job gains one priority level for every 5 seconds it waits.

## Test

    make test

Runs rows 1-13 of the specification on 127.0.0.1:5000.
