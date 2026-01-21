package main

import (
	"context"
	"custom-sched/internal"
	"github.com/spf13/pflag"
	"github.com/spf13/viper"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
)

var (
	KubeConfig    *string
	Port          *int
	SchedulerName *string
)

func main() {
	setupFlags()
	// Create a context with cancellation
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	slog.Info("Starting Scheduler with name", slog.String("name", *SchedulerName))
	// Handle OS signals for graceful shutdown
	signalChan := make(chan os.Signal, 1)
	signal.Notify(signalChan, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-signalChan
		slog.Info("Received shutdown signal, exiting...")
		cancel()
	}()

	if err := runScheduler(ctx); err != nil {
		slog.Error("Failed to run scheduler", slog.Any("error", err))
	}
}

func setupFlags() {
	// Define flags with defaults
	pflag.StringP("kubeconfig", "k", "", "Path to the kubeconfig file (env: KUBECONFIG)")
	pflag.Int("port", 8080, "Port for the scheduler to listen on (env: PORT)")
	pflag.StringP("scheduler-name", "s", "multi-node", "Name of the scheduler (env: SCHEDULER_NAME)")
	pflag.Parse()

	// Bind pflags to viper
	vip := viper.New()
	err := vip.BindPFlags(pflag.CommandLine)
	if err != nil {
		slog.Error("Failed to bind flags", slog.Any("error", err))
		os.Exit(1)
	}

	err = vip.BindEnv("kubeconfig", "KUBECONFIG")
	if err != nil {
		slog.Error("Failed to bind env var", slog.Any("error", err))
		os.Exit(1)
	}
	err = vip.BindEnv("port", "PORT")
	if err != nil {
		slog.Error("Failed to bind env var", slog.Any("error", err))
		os.Exit(1)
	}
	err = vip.BindEnv("scheduler-name", "SCHEDULER_NAME")
	if err != nil {
		slog.Error("Failed to bind env var", slog.Any("error", err))
		os.Exit(1)
	}
	vip.AutomaticEnv()

	kubeconfig := vip.GetString("kubeconfig")
	port := vip.GetInt("port")
	schedulerName := vip.GetString("scheduler-name")

	// Assign to global variables
	KubeConfig = &kubeconfig
	Port = &port
	SchedulerName = &schedulerName
}

func runScheduler(ctx context.Context) error {
	cl, clset, err := internal.SetupKubeClient(*KubeConfig)
	if err != nil {
		slog.Error("Failed to setup kube client", slog.Any("error", err))
		return err
	}
	schedChan := make(chan internal.SchedulerMessage, 100)
	deschedChan := make(chan internal.DeSchedulerMessage, 100)
	infr, err := internal.SetupInformers(schedChan, deschedChan, *SchedulerName, clset, ctx.Done())
	if err != nil {
		slog.Error("Failed to setup informers", slog.Any("error", err))
		return err
	}
	slog.Info("entering scheduler loop")
	sched := internal.NewScheduler(clset, cl, infr, *SchedulerName)
	go sched.SchedulerLoop(ctx, schedChan)
	go sched.DescheduleLoop(ctx, deschedChan)
	<-ctx.Done()
	slog.Info("Shutting down scheduler")

	return nil
}
