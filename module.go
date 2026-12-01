package trigger

import (
	core "github.com/GPA-Gruppo-Progetti-Avanzati-SRL/go-core-app"
	"github.com/GPA-Gruppo-Progetti-Avanzati-SRL/go-core-batch/s3"
	"github.com/GPA-Gruppo-Progetti-Avanzati-SRL/go-core-batch/store"
	"github.com/GPA-Gruppo-Progetti-Avanzati-SRL/go-core-batch/task"
)

// declaredTasks è la sezione tasks: del batch, supplita al modulo con un tipo suo: il batch supplisce
// la stessa []task.Config ai propri moduli, e un tipo distinto non può confondersi con quella.
type declaredTasks []task.Config

// Module wira il trigger: è l'unico entry-point. cfg è la sezione services.trigger, tasks la sezione
// tasks: del batch (svc.Batch.TasksConfig), da cui il trigger sa quali task esistono e quali hanno un
// blocco s3:. Fornisce a fx il *Trigger, che Register monta sul Router di go-core-api.
//
//	trigger.Module(&svc.Trigger, svc.Batch.TasksConfig)
//	coreapi.Module(&svc.Api, coreapi.WithRoutes(trigger.Register))
//
// Dipendenze dal grafo: store.IWorkItemStore (batch.WithStore); s3.Feeder se un task ha s3:
// (batch.WithS3(s3feed.Module)), altrimenti l'avvio fallisce dicendolo; OutcomeReader e Preparer
// facoltativi.
//
// Una config non valida fa panic qui. Il token si verifica in Register, che conosce il develop-mode
// di go-core-api: obbligatorio fuori, facoltativo dentro.
func Module(cfg *Config, tasks []task.Config, opts ...Option) {
	if err := cfg.Validate(); err != nil {
		panic(err.Error())
	}
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	core.Module("trigger", func() {
		core.Supply(cfg, o.modes...)
		core.Supply(declaredTasks(tasks), o.modes...)
		core.Supply(exposeTools(o.tools), o.modes...)
		core.Provide(provideTrigger, o.modes...)
	})
}

// Option configura Module.
type Option func(*options)

type options struct {
	modes []string
	tools bool
}

// WithModes limita il trigger ai core.Mode indicati. Vuoto = sempre attivo.
func WithModes(modes ...string) Option {
	return func(o *options) { o.modes = modes }
}

// WithTools espone le rotte del trigger anche come tool MCP (coreapi.Tool): avvio di una run, su
// un task o su un oggetto, stato con long-poll ed elenco dei task. Ha effetto solo se go-core-api
// ha il blocco `mcp:` in config. È un'opzione e non un default perché avviare un batch da un LLM
// deve essere una scelta dell'app, anche quando MCP è acceso per altre rotte.
//
// Il token resta quello delle rotte: il server MCP di huma inoltra al tool l'header Authorization
// della richiesta MCP, quindi il client MCP va configurato con `Authorization: Bearer <token>`.
func WithTools() Option {
	return func(o *options) { o.tools = true }
}

// exposeTools è il flag di WithTools nel grafo, con un tipo suo perché un bool non si confonda.
type exposeTools bool

type params struct {
	core.In
	Cfg     *Config
	Tasks   declaredTasks
	Items   store.IWorkItemStore
	Feeder  s3.Feeder     `optional:"true"`
	Outcome OutcomeReader `optional:"true"`
	Prepare Preparer      `optional:"true"`
	Tools   exposeTools
}

func provideTrigger(p params) (*Trigger, error) {
	t, err := newTrigger(p.Cfg, p.Tasks, p.Items, p.Feeder, p.Outcome, p.Prepare)
	if err != nil {
		return nil, err
	}
	t.tools = bool(p.Tools)
	return t, nil
}
