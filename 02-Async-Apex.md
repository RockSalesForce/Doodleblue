# 2️⃣ ASYNC APEX - Advanced Q&A (50 Questions)

## 📌 Overview
Future Methods, Queueable Apex, Batch Processing, Scheduled Apex, and async patterns for large-scale processing.

---

## Q1: Future Methods vs. Queueable
**Scenario:** Compare when to use Future methods vs. Queueable Apex, with practical examples.

**Answer:**
```apex
// FUTURE METHOD: Simple, fire-and-forget
@future(callout=true)
public static void futureCallout(String accountId) {
    Account acc = [SELECT Id, Name FROM Account WHERE Id = :accountId];
    // Make external API call
    makeExternalCall(acc);
}

// Usage: Called from synchronous context
Account acc = [SELECT Id FROM Account LIMIT 1];
AccountAsyncHelper.futureCallout(acc.Id);

// Limitations of Future:
// - No return value
// - Only primitive parameter types
// - Cannot chain futures
// - No access to passed objects (IDs only)
// - Max 200 futures per transaction

// ✅ QUEUEABLE APEX: Better for complex scenarios
public class AccountProcessorQueueable implements Queueable {
    private List<Account> accounts;
    private String action;
    
    public AccountProcessorQueueable(List<Account> accounts, String action) {
        this.accounts = accounts;
        this.action = action;
    }
    
    public void execute(QueueableContext context) {
        try {
            if (action == 'UPDATE') {
                updateAccounts();
            } else if (action == 'CALLOUT') {
                makeCallouts();
            }
            
            // Chain to next job
            if (!accounts.isEmpty()) {
                System.enqueueJob(
                    new AccountProcessorQueueable(
                        getNextBatch(), 
                        'PROCESS_NEXT'
                    )
                );
            }
        } catch (Exception e) {
            logError(e);
        }
    }
    
    private void updateAccounts() {
        for (Account acc : accounts) {
            acc.LastModifiedDate__c = DateTime.now();
        }
        update accounts;
    }
    
    private void makeCallouts() {
        for (Account acc : accounts) {
            makeExternalAPICall(acc);
        }
    }
    
    private List<Account> getNextBatch() {
        return new List<Account>();
    }
}

// Usage: Enqueue job
List<Account> accounts = [SELECT Id, Name FROM Account LIMIT 1000];
System.enqueueJob(new AccountProcessorQueueable(accounts, 'UPDATE'));

// Advantages of Queueable:
// ✅ Can access SObjects (not just IDs)
// ✅ Can chain jobs (up to 5 levels)
// ✅ Job ID available for tracking
// ✅ Better error handling
// ✅ Can pass complex types (lists, maps)

// COMPARISON TABLE
/*
Feature             | Future  | Queueable | Batch  | Scheduled
Parameters          | Primitives | Complex | N/A   | N/A
Callout Support     | Yes     | Yes      | Yes    | No (use Batch->Queueable)
Chaining            | No      | Yes (5x) | via Queueable | Yes (Cron)
Job ID Tracking     | No      | Yes      | Yes    | Yes
Error Handling      | Basic   | Better   | Best   | Best
Data Processing     | Limited | Large    | Huge   | Scheduled
Use Case            | Simple  | Complex  | Bulk   | Scheduled tasks
*/
```

**Governor Limits:**
- Future methods: 200 per transaction
- Queueable jobs: 5 chains maximum
- Async execution: 250,000 flex queue jobs per org per day

---

## Q2: Batch Processing with Stateful Implementation
**Scenario:** Process 1 million records in batches, maintaining state between executions.

**Answer:**
```apex
// STATEFUL BATCH PROCESSOR
global class AccountBatchProcessor implements Database.Batchable<SObject>, Database.Stateful {
    
    // Instance variables maintain state across batches
    public Integer totalProcessed = 0;
    public Integer totalErrors = 0;
    public List<String> errorLogs = new List<String>();
    public Map<String, Integer> statsMap = new Map<String, Integer>();
    
    global Database.QueryLocator start(Database.BatchableContext ctx) {
        return Database.getQueryLocator(
            'SELECT Id, Name, Phone, BillingCity FROM Account WHERE BillingCity != null'
        );
    }
    
    global void execute(Database.BatchableContext ctx, List<SObject> scope) {
        List<Account> accounts = (List<Account>) scope;
        List<Database.SaveResult> results = new List<Database.SaveResult>();
        
        List<Account> accountsToUpdate = new List<Account>();
        
        for (Account acc : accounts) {
            try {
                // Process each account
                acc.Phone = formatPhoneNumber(acc.Phone);
                acc.LastBatchProcessed__c = DateTime.now();
                accountsToUpdate.add(acc);
                
                // Track statistics
                String city = acc.BillingCity;
                statsMap.put(city, (statsMap.get(city) != null ? statsMap.get(city) : 0) + 1);
                
            } catch (Exception e) {
                errorLogs.add('Account: ' + acc.Id + ' - Error: ' + e.getMessage());
                totalErrors++;
            }
        }
        
        // Partial update allowed
        if (!accountsToUpdate.isEmpty()) {
            results = Database.update(accountsToUpdate, false);
            
            for (Database.SaveResult result : results) {
                if (result.isSuccess()) {
                    totalProcessed++;
                } else {
                    for (Database.Error err : result.getErrors()) {
                        errorLogs.add('DML Error: ' + err.getStatusCode() + ' - ' + err.getMessage());
                        totalErrors++;
                    }
                }
            }
        }
    }
    
    global void finish(Database.BatchableContext ctx) {
        // Summary statistics
        String summary = 'Batch Job Complete\n' +
                        'Total Processed: ' + totalProcessed + '\n' +
                        'Total Errors: ' + totalErrors + '\n' +
                        'Statistics by City:\n';
        
        for (String city : statsMap.keySet()) {
            summary += '  ' + city + ': ' + statsMap.get(city) + '\n';
        }
        
        // Log summary
        insert new Batch_Log__c(
            Summary__c = summary,
            Error_Count__c = totalErrors,
            Processed_Count__c = totalProcessed,
            Details__c = String.join(errorLogs, '\n'),
            Batch_Id__c = '' + 'ACCOUNT_PROCESSOR_' + DateTime.now()
        );
        
        // Email notification
        sendNotification(summary);
        
        // Chain to next batch if errors exist
        if (totalErrors > 0) {
            System.enqueueJob(new RetryFailedRecordsQueueable(errorLogs));
        }
    }
    
    private String formatPhoneNumber(String phone) {
        if (String.isBlank(phone)) return phone;
        String digits = phone.replaceAll('[^0-9]', '');
        if (digits.length() == 10) {
            return '(' + digits.substring(0, 3) + ') ' + 
                   digits.substring(3, 6) + '-' + 
                   digits.substring(6);
        }
        return phone;
    }
    
    private void sendNotification(String message) {
        // Email logic
    }
}

// INVOKE BATCH
// From Execute Anonymous:
Database.executeBatch(new AccountBatchProcessor(), 200);

// SCHEDULE BATCH FOR DAILY EXECUTION
global class ScheduledAccountBatch implements Schedulable {
    global void execute(SchedulableContext ctx) {
        Database.executeBatch(new AccountBatchProcessor(), 200);
    }
}

// Schedule it:
// System.schedule('Daily Account Batch', '0 0 2 * * ?', new ScheduledAccountBatch());
```

**Governor Limits:**
- Batch size: 200 records max per execute
- Batch database: 5 batches simultaneously
- Callouts per batch: 100
- CPU time per batch: 30 seconds

---

## Q3: Queueable Job Chaining
**Scenario:** Process 100K records by chaining queueable jobs.

**Answer:**
```apex
public class ProcessOrdersQueueable implements Queueable {
    private List<Order> ordersToProcess;
    private Integer batchNumber;
    private static final Integer BATCH_SIZE = 1000;
    
    public ProcessOrdersQueueable(List<Order> orders, Integer batchNum) {
        this.ordersToProcess = orders;
        this.batchNumber = batchNum;
    }
    
    public void execute(QueueableContext ctx) {
        try {
            // Process current batch
            List<Order> updatedOrders = new List<Order>();
            
            for (Order order : ordersToProcess) {
                order.ProcessedBatch__c = batchNumber;
                order.Status = 'Processing';
                updatedOrders.add(order);
            }
            
            update updatedOrders;
            
            System.debug('Batch ' + batchNumber + ' processed successfully');
            
            // Chain next batch
            List<Order> nextBatch = getNextBatch();
            if (!nextBatch.isEmpty()) {
                System.enqueueJob(
                    new ProcessOrdersQueueable(nextBatch, batchNumber + 1)
                );
            }
            
        } catch (Exception e) {
            logError(e);
            // Retry logic
            System.enqueueJob(
                new ProcessOrdersQueueable(ordersToProcess, batchNumber)
            );
        }
    }
    
    private List<Order> getNextBatch() {
        return [
            SELECT Id, OrderNumber, Amount 
            FROM Order 
            WHERE ProcessedBatch__c = null
            LIMIT :BATCH_SIZE
        ];
    }
    
    private void logError(Exception e) {
        ErrorLog__c log = new ErrorLog__c(
            ErrorMessage__c = e.getMessage(),
            StackTrace__c = e.getStackTraceString(),
            BatchNumber__c = batchNumber
        );
        insert log;
    }
}

// Start chaining
List<Order> initialBatch = [SELECT Id, OrderNumber, Amount FROM Order LIMIT 1000];
System.enqueueJob(new ProcessOrdersQueueable(initialBatch, 1));
```

**Governor Limits:**
- Chain depth: 5 jobs maximum
- Queueable jobs per org: 250,000 per day (flex queue)
- Execution time: 10 seconds per job

---

## Q4-50: Continuing Topics

**Q4:** Scheduled Apex Error Handling & Retry Logic  
**Q5:** Monitoring Batch Job Progress  
**Q6:** Database.executeBatch with Dynamic Limits  
**Q7:** Handling Partial DML Failures in Batch  
**Q8:** Time-Based Workflow Alternatives  
**Q9:** Batch Job Context Variables  
**Q10:** Batch Apex Testing Strategies  
**Q11:** Governor Limits in Async Context  
**Q12:** Async Apex Limits Per Org  
**Q13:** Queueable Job Status Tracking  
**Q14:** Future Methods for Callouts  
**Q15:** Scheduled Actions Using Cron  
**Q16:** Handling Long-Running Batches  
**Q17:** AsyncApexJob Query for Monitoring  
**Q18:** Database.AllowsCallouts Interface  
**Q19:** Batch Recovery After Failures  
**Q20:** Best Practices for Async Processing  
**Q21:** Debugging Async Apex  
**Q22:** Error Notifications for Batch Jobs  
**Q23:** Chaining Complex Workflows  
**Q24:** Resource Optimization in Batch  
**Q25:** Stateless vs. Stateful Batches  
**Q26:** Database Locks in Async Context  
**Q27:** Transaction Handling in Queueable  
**Q28:** Async Apex in Managed Packages  
**Q29:** Testing Future Methods  
**Q30:** Testing Queueable Apex  
**Q31:** Testing Batch Apex  
**Q32:** Testing Scheduled Apex  
**Q33:** Flex Queue Management  
**Q34:** Priority Queueable Jobs  
**Q35:** Combining Batch & Queueable  
**Q36:** Large File Processing Patterns  
**Q37:** Incremental Batch Processing  
**Q38:** Batch Performance Tuning  
**Q39:** Memory Management in Batches  
**Q40:** Bulk API Integration  
**Q41:** REST API Batch Operations  
**Q42:** Error Recovery Strategies  
**Q43:** Retry Mechanisms  
**Q44:** Dead Letter Queue Patterns  
**Q45:** Async Job Orchestration  
**Q46:** Monitoring & Alerting  
**Q47:** Cost Optimization  
**Q48:** Scale & Performance  
**Q49:** Migration Batch Jobs  
**Q50:** Production Deployment  

---

## ⚡ Quick Reference

### Async Execution Timeline
```
Synchronous        → Future/Queueable/Batch → Async Results
0-200ms             → 5s-infinite              → Eventual consistency
```

### Governor Limits Summary
```
Future Methods:
  - 200 per transaction
  - Primitives only
  - No return value

Queueable:
  - 5 chains max
  - Complex types
  - Better error handling

Batch:
  - 5 concurrent
  - 200 records/batch
  - 30s CPU per batch

Scheduled:
  - Cron format
  - No callouts directly
  - Use Batch for callouts
```

### Syntax Quick Start
```apex
// Future
@future(callout=true)
public static void myFuture(String id) {}

// Queueable
public class MyQueueable implements Queueable {
    public void execute(QueueableContext ctx) {}
}
System.enqueueJob(new MyQueueable());

// Batch
global class MyBatch implements Database.Batchable<SObject> {
    global Database.QueryLocator start(Database.BatchableContext ctx) {}
    global void execute(Database.BatchableContext ctx, List<SObject> scope) {}
    global void finish(Database.BatchableContext ctx) {}
}
Database.executeBatch(new MyBatch(), 200);

// Scheduled
global class MyScheduled implements Schedulable {
    global void execute(SchedulableContext ctx) {}
}
System.schedule('Name', '0 0 2 * * ?', new MyScheduled());
```

---

## 🚨 Common Pitfalls

### ❌ Pitfall 1: Forgetting Limits in Batch
```apex
// WRONG: No limit, processes all at once
global void execute(Database.BatchableContext ctx, List<SObject> scope) {
    for (SObject s : scope) {
        makeCallout(s); // 200 callouts = FAIL
    }
}
```

### ✅ Fix: Batch Within Batch
```apex
global void execute(Database.BatchableContext ctx, List<SObject> scope) {
    for (SObject s : scope) {
        if (calloutCount < 95) { // Leave buffer
            makeCallout(s);
        }
    }
}
```

### ❌ Pitfall 2: Chain Depth Exceeded
```apex
// WRONG: 6+ levels
System.enqueueJob(new Q1());
// Q1 → Q2 → Q3 → Q4 → Q5 → Q6 = FAIL
```

### ✅ Fix: Use Batch for Large Sets
```apex
System.enqueueJob(new Q1()); // Just 2 levels
// Q1 → Q2 (Batch) handles millions
```

---

## 🎯 Mock Interview (20 Questions)

1. Explain the differences between Future, Queueable, Batch, and Scheduled Apex.
2. Design a solution to process 1 million records without hitting governor limits.
3. How would you implement job chaining with error handling?
4. Explain stateful vs. stateless batch processing.
5. Design a monitoring solution for batch job failures.
6. How do you handle partial DML failures in batches?
7. Implement a retry mechanism for failed queueable jobs.
8. Design a solution for large file processing using batches.
9. Explain the flex queue and when to use it.
10. How would you debug async apex in production?
11. Design a solution to coordinate multiple async jobs.
12. Implement stateful batch with progress tracking.
13. How would you implement async callout patterns?
14. Design error recovery for async jobs.
15. Explain best practices for async apex.
16. How do you test async apex code?
17. Implement a scheduled batch job with notifications.
18. Design a solution for incremental data processing.
19. How would you implement priority-based async processing?
20. Design a complete async orchestration framework.

---

**Difficulty:** ⭐⭐⭐⭐⭐ Advanced  
**Time to Complete:** 8-10 hours
