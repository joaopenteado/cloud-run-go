package run

import "testing"

func TestInstanceFunctions(t *testing.T) {
	clearEnvironment(t)
	if OnCloudRun() || Service() != "" || Job() != "" || WorkerPool() != "" || Revision() != "" || Execution() != "" {
		t.Fatal("instance functions report Cloud Run with a clear environment")
	}

	t.Setenv(serviceVariable, "api")
	t.Setenv(revisionVariable, "api-00001-abc")
	if !OnCloudRun() || Service() != "api" || Revision() != "api-00001-abc" {
		t.Errorf("service: OnCloudRun=%v Service=%q Revision=%q", OnCloudRun(), Service(), Revision())
	}

	clearEnvironment(t)
	t.Setenv(jobVariable, "nightly")
	t.Setenv(executionVariable, "nightly-x7k2p")
	if !OnCloudRun() || Job() != "nightly" || Execution() != "nightly-x7k2p" {
		t.Errorf("job: OnCloudRun=%v Job=%q Execution=%q", OnCloudRun(), Job(), Execution())
	}

	clearEnvironment(t)
	t.Setenv(workerPoolVariable, "consumers")
	t.Setenv(poolRevisionVariable, "consumers-00002-def")
	if !OnCloudRun() || WorkerPool() != "consumers" || Revision() != "consumers-00002-def" {
		t.Errorf("worker pool: OnCloudRun=%v WorkerPool=%q Revision=%q", OnCloudRun(), WorkerPool(), Revision())
	}
}

func TestTask(t *testing.T) {
	for _, test := range []struct {
		name                  string
		index, count, attempt string
		want                  TaskInfo
		wantErr               bool
	}{
		{name: "outside a job", want: TaskInfo{Index: 0, Count: 1, Attempt: 0}},
		{name: "valid", index: "3", count: "10", attempt: "2", want: TaskInfo{Index: 3, Count: 10, Attempt: 2}},
		{name: "last task", index: "9", count: "10", attempt: "0", want: TaskInfo{Index: 9, Count: 10}},
		{name: "index not a number", index: "x", count: "10", want: TaskInfo{Index: 0, Count: 10}, wantErr: true},
		{name: "negative index", index: "-1", count: "10", want: TaskInfo{Index: 0, Count: 10}, wantErr: true},
		{name: "zero count", index: "0", count: "0", want: TaskInfo{Index: 0, Count: 1}, wantErr: true},
		{name: "negative attempt", attempt: "-2", want: TaskInfo{Count: 1}, wantErr: true},
		{name: "index past count", index: "10", count: "10", want: TaskInfo{Index: 0, Count: 10}, wantErr: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			clearEnvironment(t)
			t.Setenv(taskIndexVariable, test.index)
			t.Setenv(taskCountVariable, test.count)
			t.Setenv(taskAttemptVariable, test.attempt)

			got, err := taskFromEnvironment()
			if got != test.want || (err != nil) != test.wantErr {
				t.Errorf("taskFromEnvironment() = %+v, %v; want %+v, error %v", got, err, test.want, test.wantErr)
			}
			if Task() != got {
				t.Errorf("Task() = %+v, want %+v", Task(), got)
			}
		})
	}
}

func TestLogLevel(t *testing.T) {
	for value, want := range map[string]string{
		"":          "INFO",
		"debug":     "DEBUG",
		"INFO":      "INFO",
		"warn":      "WARN",
		"WARNING":   "WARN",
		"warning+1": "WARN+1",
		"error":     "ERROR",
		"info+2":    "INFO+2",
	} {
		t.Setenv(logLevelVariable, value)
		got, err := logLevel()
		if err != nil || got.String() != want {
			t.Errorf("LOG_LEVEL=%q: got %v, %v; want %s", value, got, err, want)
		}
	}
	t.Setenv(logLevelVariable, "verbose")
	if _, err := logLevel(); err == nil {
		t.Error("LOG_LEVEL=verbose accepted")
	}
}
