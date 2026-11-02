package datascope

import (
	"strings"
	"time"
)

type Date time.Time

func (d Date) MarshalJSON() ([]byte, error) {
	if time.Time(d).IsZero() {
		return []byte("null"), nil
	}
	return []byte(time.Time(d).Format(`"2006-01-02"`)), nil
}

func (d *Date) UnmarshalJSON(buf []byte) error {
	str := string(buf)
	if str == "null" || str == `""` {
		*d = Date(time.Time{})
		return nil
	}
	str = strings.Trim(str, `"`)
	t, err := time.Parse(time.DateOnly, str)
	if err != nil {
		return err
	}
	*d = Date(t)
	return nil
}
