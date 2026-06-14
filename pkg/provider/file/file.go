package file

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/traefik/traefik/v2/pkg/config/dynamic"
	"github.com/traefik/traefik/v2/pkg/log"
	"github.com/traefik/traefik/v2/pkg/safe"
	"github.com/traefik/traefik/v2/pkg/templates"
)

// Provider holds configuration of the provider.
type Provider struct {
	Directory                 string `description:"Regexp, directory or file to watch." export:"true"`
	Watch                     bool   `description:"Watch provider." export:"true"`
	Filename                  string `description:"Override default configuration template file." export:"true"`
	DebugLogGeneratedTemplate bool   `description:"Enable debug logging of generated template." export:"true"`

	configurations map[string]*dynamic.Configuration
}

// Init the provider.
func (p *Provider) Init() error {
	return nil
}

// Provide allows the file provider to provide configurations to traefik.
func (p *Provider) Provide(configurationChan chan<- dynamic.Message, pool *safe.Pool) error {
	p.configurations = make(map[string]*dynamic.Configuration)

	if p.Watch {
		if err := p.watch(configurationChan, pool); err != nil {
			return err
		}
	} else {
		files, err := p.getFiles()
		if err != nil {
			return err
		}

		for _, fileName := range files {
			configuration, err := p.loadConfigFile(fileName)
			if err != nil {
				return err
			}
			p.configurations[fileName] = configuration
		}

		configurationChan <- dynamic.Message{
			ProviderName:  "file",
			Configuration: p.BuildConfiguration(),
		}
	}

	return nil
}

func (p *Provider) watch(configurationChan chan<- dynamic.Message, pool *safe.Pool) error {
	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		return fmt.Errorf("error creating file watcher: %w", err)
	}

	var files []string
	if len(p.Directory) > 0 {
		err = watcher.Add(p.Directory)
		if err != nil {
			return fmt.Errorf("error adding directory %s to watcher: %w", p.Directory, err)
		}

		files, err = p.getFiles()
		if err != nil {
			return fmt.Errorf("error getting files: %w", err)
		}
	} else {
		err = watcher.Add(p.Filename)
		if err != nil {
			return fmt.Errorf("error adding file %s to watcher: %w", p.Filename, err)
		}

		files = append(files, p.Filename)
	}

	for _, fileName := range files {
		configuration, err := p.loadConfigFile(fileName)
		if err != nil {
			log.WithoutContext().Errorf("Error loading configuration file: %s", err)
			continue
		}
		p.configurations[fileName] = configuration
	}

	configurationChan <- dynamic.Message{
		ProviderName:  "file",
		Configuration: p.BuildConfiguration(),
	}

	pool.GoCtx(func(ctx context.Context) {
		defer watcher.Close()

		var timer *time.Timer
		for {
			select {
			case <-ctx.Done():
				return
			case event, ok := <-watcher.Events:
				if !ok {
					return
				}

				logger := log.FromContext(ctx)
				logger.Debugf("File provider event: %s", event)

				if event.Op&fsnotify.Write == fsnotify.Write || event.Op&fsnotify.Create == fsnotify.Create {
					if timer != nil {
						timer.Stop()
					}

					timer = time.AfterFunc(100*time.Millisecond, func() {
						configuration, err := p.loadConfigFile(event.Name)
						if err != nil {
							logger.Errorf("Error loading configuration file: %s", err)
							return
						}
						p.configurations[event.Name] = configuration

						configurationChan <- dynamic.Message{
							ProviderName:  "file",
							Configuration: p.BuildConfiguration(),
						}
					})
				} else if event.Op&fsnotify.Remove == fsnotify.Remove || event.Op&fsnotify.Rename == fsnotify.Rename {
					if timer != nil {
						timer.Stop()
					}

					timer = time.AfterFunc(100*time.Millisecond, func() {
						delete(p.configurations, event.Name)

						configurationChan <- dynamic.Message{
							ProviderName:  "file",
							Configuration: p.BuildConfiguration(),
						}
					})
				}
			case err, ok := <-watcher.Errors:
				if !ok {
					return
				}
				log.WithoutContext().Errorf("Watcher error: %s", err)
			}
		}
	})

	return nil
}

func (p *Provider) getFiles() ([]string, error) {
	var files []string

	if len(p.Directory) > 0 {
		directory, err := filepath.Abs(p.Directory)
		if err != nil {
			return nil, err
		}

		err = filepath.Walk(directory, func(path string, info os.FileInfo, err error) error {
			if err != nil {
				return err
			}

			if !info.IsDir() && (strings.HasSuffix(path, ".yml") || strings.HasSuffix(path, ".yaml") || strings.HasSuffix(path, ".toml")) {
				files = append(files, path)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	} else if len(p.Filename) > 0 {
		filename, err := filepath.Abs(p.Filename)
		if err != nil {
			return nil, err
		}
		files = append(files, filename)
	}

	return files, nil
}

func (p *Provider) loadConfigFile(filename string) (*dynamic.Configuration, error) {
	codeTemplate, err := templates.ReadFile(filename)
	if err != nil {
		return nil, err
	}

	configuration := &dynamic.Configuration{}
	err = templates.DecodeContent(codeTemplate, configuration)
	if err != nil {
		return nil, err
	}

	return configuration, nil
}

// BuildConfiguration merges all configurations.
func (p *Provider) BuildConfiguration() *dynamic.Configuration {
	configurations := make(map[string]*dynamic.Configuration)
	for keys, configuration := range p.configurations {
		configurations[keys] = configuration
	}

	return templates.MergeConfiguration(configurations)
}
