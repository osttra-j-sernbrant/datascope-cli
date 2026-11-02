package main

import (
	"bufio"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"sort"
	"strings"

	"datascope-cli/pkg/datascope"

	"github.com/joho/godotenv"
	"github.com/urfave/cli/v3"
)

func readLines(fn string) ([]string, error) {
	var lines []string
	f, err := os.Open(fn)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	s := bufio.NewScanner(f)
	for s.Scan() {
		line := strings.TrimSpace(s.Text())
		if line != "" && !strings.HasPrefix(line, "#") {
			lines = append(lines, line)
		}
	}
	if err := s.Err(); err != nil {
		return nil, err
	}
	return lines, nil
}

func parseIdentifiers(args []string) ([]string, error) {
	var identifiers []string
	for _, arg := range args {
		if strings.HasPrefix(arg, "@") {
			lines, err := readLines(arg[1:])
			if err != nil {
				return nil, err
			}
			identifiers = append(identifiers, lines...)
		} else {
			identifiers = append(identifiers, arg)
		}
	}
	if len(identifiers) == 0 {
		return nil, fmt.Errorf("no identifiers provided")
	}
	return identifiers, nil
}

func parseFields(arg string, fieldSet map[string][]string) ([]string, error) {
	fields, ok := fieldSet[arg]
	if !ok && arg != "" {
		if strings.HasPrefix(arg, "@") {
			lines, err := readLines(arg[1:])
			if err != nil {
				return nil, err
			}
			fields = lines
		} else if strings.HasPrefix(arg, "+") {
			fields = append(slices.Clone(fieldSet["DEFAULT"]), strings.Split(arg[1:], ",")...)
		} else {
			fields = strings.Split(arg, ",")
		}
		for i := range fields {
			fields[i] = strings.TrimSpace(fields[i])
		}
	}
	if len(fields) == 0 {
		fields = slices.Clone(fieldSet["DEFAULT"])
	}
	return fields, nil
}

func printExtractionResponseCSV(resp *datascope.ExtractionResponse, fields []string, cmd *cli.Command) error {
	if len(resp.Contents) == 0 {
		return nil
	}

	w := csv.NewWriter(os.Stdout)

	headers := fields
	if len(headers) == 0 {
		for k := range resp.Contents[0] {
			headers = append(headers, k)
		}
		sort.Strings(headers)
	}

	if err := w.Write(headers); err != nil {
		return err
	}

	for _, row := range resp.Contents {
		var line []string
		for _, h := range headers {
			v := row[h]
			if v == nil {
				line = append(line, "")
			} else {
				line = append(line, fmt.Sprint(v))
			}
		}
		if err := w.Write(line); err != nil {
			return err
		}
	}

	w.Flush()
	return w.Error()
}

func printExtractionResponse(resp *datascope.ExtractionResponse, fields []string, cmd *cli.Command) error {
	if cmd.Bool("csv") {
		return printExtractionResponseCSV(resp, fields, cmd)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(resp.Contents); err != nil {
		return err
	}

	if cmd.Bool("verbose") {
		fmt.Println("\nNOTES\n" + strings.Join(resp.Notes, "\n"))
	}
	return nil
}

func newApp() *cli.Command {
	var c *datascope.Client

	return &cli.Command{
		Name:  "datascope-cli",
		Usage: "CLI for Refinitiv DataScope Select API",
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:      "env-file",
				Usage:     "Path to .env file to load environment variables from",
				TakesFile: true,
			},
			&cli.BoolFlag{
				Name:  "debug",
				Usage: "Enable debug logging",
			},
			&cli.BoolFlag{
				Name:  "csv",
				Usage: "Output as CSV",
			},
			&cli.BoolFlag{
				Name:    "verbose",
				Aliases: []string{"v"},
				Usage:   "Verbose mode",
			},
		},
		Before: func(ctx context.Context, cmd *cli.Command) (context.Context, error) {
			if cmd.IsSet("env-file") {
				envFile := cmd.String("env-file")
				if err := godotenv.Load(envFile); err != nil {
					return ctx, cli.Exit(fmt.Sprintf("failed to load env file %q: %v", envFile, err), 2)
				}
			}

			username := os.Getenv("DATASCOPE_USERNAME")
			password := os.Getenv("DATASCOPE_PASSWORD")

			if username == "" || password == "" {
				return ctx, cli.Exit("username and password must be provided via environment variables (DATASCOPE_USERNAME, DATASCOPE_PASSWORD)", 2)
			}

			c = datascope.NewClient(username, password)
			c.Debug = cmd.Bool("debug")
			return ctx, nil
		},
		Commands: []*cli.Command{
			{
				Name:  "extract",
				Usage: "Extract instrument",
				Commands: []*cli.Command{
					{
						Name:    "endofday",
						Usage:   "Extract end of day",
						Aliases: []string{"eod"},
						Flags: []cli.Flag{
							&cli.StringFlag{
								Name:  "fields",
								Value: "DEFAULT",
								Usage: "Fields to extract (DEFAULT, ALL, or [+]comma-separated list)",
							},
						},
						Action: func(ctx context.Context, cmd *cli.Command) error {
							fields, err := parseFields(cmd.String("fields"), datascope.EndOfDayFields)
							if err != nil {
								return err
							}

							identifiers, err := parseIdentifiers(cmd.Args().Slice())
							if err != nil {
								return err
							}

							resp, err := c.ExtractEndOfDay(identifiers, fields)
							if err != nil {
								return err
							}

							return printExtractionResponse(resp, fields, cmd)
						},
					},
					{
						Name:    "composite",
						Usage:   "Extract composite",
						Aliases: []string{"comp"},
						Flags: []cli.Flag{
							&cli.StringFlag{
								Name:  "fields",
								Value: "DEFAULT",
								Usage: "Fields to extract (DEFAULT, ALL, or [+]comma-separated list)",
							},
						},
						Action: func(ctx context.Context, cmd *cli.Command) error {
							fields, err := parseFields(cmd.String("fields"), datascope.CompositeFields)
							if err != nil {
								return err
							}

							identifiers, err := parseIdentifiers(cmd.Args().Slice())
							if err != nil {
								return err
							}

							resp, err := c.ExtractComposite(identifiers, fields)
							if err != nil {
								return err
							}

							return printExtractionResponse(resp, fields, cmd)
						},
					},
					{
						Name:    "pricehistory",
						Usage:   "Extract price history",
						Aliases: []string{"ph"},
						Flags: []cli.Flag{
							&cli.StringFlag{
								Name:  "fields",
								Value: "DEFAULT",
								Usage: "Fields to extract (DEFAULT, ALL, or [+]comma-separated list)",
							},
							&cli.StringFlag{
								Name:  "date",
								Usage: "Date (YYYY-MM-DD)",
							},
							&cli.IntFlag{
								Name:  "days",
								Usage: "Number of days of history",
								Value: 20,
							},
							&cli.StringFlag{
								Name:  "start-date",
								Usage: "Start date (YYYY-MM-DD)",
							},
							&cli.StringFlag{
								Name:  "end-date",
								Usage: "End date (YYYY-MM-DD)",
							},
						},
						Action: func(ctx context.Context, cmd *cli.Command) error {
							fields, err := parseFields(cmd.String("fields"), datascope.PriceHistoryFields)
							if err != nil {
								return err
							}

							identifiers, err := parseIdentifiers(cmd.Args().Slice())
							if err != nil {
								return err
							}
							startDate := cmd.String("start-date")
							endDate := cmd.String("end-date")
							if cmd.IsSet("date") {
								startDate = cmd.String("date")
								endDate = startDate
							}
							resp, err := c.ExtractPriceHistory(identifiers, fields, cmd.Int("days"), startDate, endDate)
							if err != nil {
								return err
							}
							return printExtractionResponse(resp, fields, cmd)
						},
					},
					{
						Name:  "intraday",
						Usage: "Extract intraday pricing",
						Flags: []cli.Flag{
							&cli.StringFlag{
								Name:  "fields",
								Value: "DEFAULT",
								Usage: "Fields to extract (DEFAULT, ALL, or [+]comma-separated list)",
							},
						},
						Action: func(ctx context.Context, cmd *cli.Command) error {
							fields, err := parseFields(cmd.String("fields"), datascope.IntradayFields)
							if err != nil {
								return err
							}

							identifiers, err := parseIdentifiers(cmd.Args().Slice())
							if err != nil {
								return err
							}

							resp, err := c.ExtractIntraday(identifiers, fields)
							if err != nil {
								return err
							}
							return printExtractionResponse(resp, fields, cmd)
						},
					},
					{
						Name:    "corporateactions",
						Usage:   "Extract corporate actions",
						Aliases: []string{"ca"},
						Action: func(ctx context.Context, cmd *cli.Command) error {
							fields := datascope.CorporateActionsFields["DEFAULT"]

							identifiers, err := parseIdentifiers(cmd.Args().Slice())
							if err != nil {
								return err
							}

							resp, err := c.ExtractCorporateActions(identifiers, fields)
							if err != nil {
								return err
							}
							return printExtractionResponse(resp, fields, cmd)
						},
					},
					{
						Name:    "termsandconditions",
						Usage:   "Extract terms and conditions",
						Aliases: []string{"tc"},
						Flags: []cli.Flag{
							&cli.StringFlag{
								Name:  "fields",
								Value: "DEFAULT",
								Usage: "Fields to extract (DEFAULT, ALL, or [+]comma-separated list)",
							},
							&cli.StringFlag{
								Name:  "date",
								Usage: "Date (YYYY-MM-DD)",
							},
							&cli.IntFlag{
								Name:  "days",
								Usage: "Number of days of history",
							},
							&cli.StringFlag{
								Name:  "start-date",
								Usage: "Start date (YYYY-MM-DD)",
							},
							&cli.StringFlag{
								Name:  "end-date",
								Usage: "End date (YYYY-MM-DD)",
							},
						},
						Action: func(ctx context.Context, cmd *cli.Command) error {
							fields, err := parseFields(cmd.String("fields"), datascope.TermsAndConditionsFields)
							if err != nil {
								return err
							}

							identifiers, err := parseIdentifiers(cmd.Args().Slice())
							if err != nil {
								return err
							}

							startDate := cmd.String("start-date")
							endDate := cmd.String("end-date")
							if cmd.IsSet("date") {
								startDate = cmd.String("date")
								endDate = startDate
							}
							days := 0
							if cmd.IsSet("days") {
								days = cmd.Int("days")
							}
							resp, err := c.ExtractTermsAndConditions(identifiers, fields, days, startDate, endDate)
							if err != nil {
								return err
							}
							return printExtractionResponse(resp, fields, cmd)
						},
					},
				},
			},
			{
				Name:  "search",
				Usage: "Search instrument",
				Action: func(ctx context.Context, cmd *cli.Command) error {
					identifiers, err := parseIdentifiers(cmd.Args().Slice())
					if err != nil {
						return err
					}

					var allResults []map[string]any
					for _, id := range identifiers {
						resp, err := c.Search(id)
						if err != nil {
							return err
						}
						allResults = append(allResults, resp.Value...)
					}

					b, err := json.MarshalIndent(allResults, "", "  ")
					if err != nil {
						return err
					}
					fmt.Println(string(b))

					return nil
				},
			},
		},
	}
}

func main() {
	cmd := newApp()
	if err := cmd.Run(context.Background(), os.Args); err != nil {
		fmt.Fprintln(os.Stderr, err)
		if exitErr, ok := err.(cli.ExitCoder); ok {
			os.Exit(exitErr.ExitCode())
		}
		os.Exit(1)
	}
}
