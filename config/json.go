package config

import (
	"encoding/json"
)

func (c *ClickHouse) MarshalJSON() ([]byte, error) {
	type ClickHouseRaw ClickHouse

	// make copy
	a := *c

	a.URL = RedactURL(a.URL)

	if len(a.QueryParams) > 0 {
		queryParams := make([]QueryParam, len(a.QueryParams))
		copy(queryParams, a.QueryParams)

		for i := range queryParams {
			queryParams[i].URL = RedactURL(queryParams[i].URL)
		}

		a.QueryParams = queryParams
	}

	return json.Marshal((*ClickHouseRaw)(&a))
}
