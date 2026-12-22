package run

import (
	"fmt"
	"os"
	"strconv"
)

// Environment variables Cloud Run sets. See
// https://cloud.google.com/run/docs/container-contract#env-vars.
const (
	serviceVariable      = "K_SERVICE"
	revisionVariable     = "K_REVISION"
	poolRevisionVariable = "CLOUD_RUN_REVISION"
	jobVariable          = "CLOUD_RUN_JOB"
	executionVariable    = "CLOUD_RUN_EXECUTION"
	taskIndexVariable    = "CLOUD_RUN_TASK_INDEX"
	taskAttemptVariable  = "CLOUD_RUN_TASK_ATTEMPT"
	taskCountVariable    = "CLOUD_RUN_TASK_COUNT"
	workerPoolVariable   = "CLOUD_RUN_WORKER_POOL"
	portVariable         = "PORT"
	logLevelVariable     = "LOG_LEVEL"
	projectVariable      = "GOOGLE_CLOUD_PROJECT"
	regionVariable       = "GOOGLE_CLOUD_REGION"
	sdkDisabledVariable  = "OTEL_SDK_DISABLED"

	telemetryFlushVariable = "TELEMETRY_FLUSH"
)

// Service returns the name of the Cloud Run service, or "" outside a
// service.
func Service() string { return os.Getenv(serviceVariable) }

// Revision returns the name of the running revision of a Cloud Run service
// or worker pool, or "" elsewhere.
func Revision() string {
	if r := os.Getenv(revisionVariable); r != "" {
		return r
	}
	return os.Getenv(poolRevisionVariable)
}

// Job returns the name of the Cloud Run job, or "" outside a job.
func Job() string { return os.Getenv(jobVariable) }

// Execution returns the name of the running job execution, or "" outside a
// job.
func Execution() string { return os.Getenv(executionVariable) }

// WorkerPool returns the name of the Cloud Run worker pool, or "" outside a
// worker pool.
func WorkerPool() string { return os.Getenv(workerPoolVariable) }

// OnCloudRun reports whether the program runs as a Cloud Run service, job or
// worker pool.
func OnCloudRun() bool {
	return Service() != "" || Job() != "" || WorkerPool() != ""
}

// TaskInfo describes one task of a Cloud Run job execution, as returned by
// [Task].
type TaskInfo struct {
	// Index is this task's position, from 0 to Count-1. Use it to split work
	// between tasks.
	Index int
	// Count is the number of tasks in the execution.
	Count int
	// Attempt counts retries of this task, from 0 for the first try.
	Attempt int
}

// Task returns this task's index, count and attempt. Outside a job it
// returns Index 0, Count 1 and Attempt 0, as for a job with one task.
//
// [Main] checks the variables at startup and fails before the program's
// function runs if one is malformed, so in a program started by Main the
// result is always valid.
func Task() TaskInfo {
	t, _ := taskFromEnvironment()
	return t
}

// taskFromEnvironment parses the task variables. On error, it returns the
// defaults for any malformed value.
func taskFromEnvironment() (TaskInfo, error) {
	t := TaskInfo{Index: 0, Count: 1, Attempt: 0}
	var err error
	parse := func(variable string, minimum int, into *int) {
		value := os.Getenv(variable)
		if value == "" {
			return
		}
		n, parseErr := strconv.Atoi(value)
		if parseErr != nil || n < minimum {
			if err == nil {
				err = fmt.Errorf("run: %s=%q is not an integer of at least %d", variable, value, minimum)
			}
			return
		}
		*into = n
	}
	parse(taskIndexVariable, 0, &t.Index)
	parse(taskCountVariable, 1, &t.Count)
	parse(taskAttemptVariable, 0, &t.Attempt)
	if err == nil && t.Index >= t.Count {
		err = fmt.Errorf("run: %s=%d is not below %s=%d", taskIndexVariable, t.Index, taskCountVariable, t.Count)
		t.Index = 0
	}
	return t, err
}
