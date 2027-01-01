package mtfdb

import (
	"context"
	"fmt"

	"github.com/pbs-plus/pbs-plus/internal/log"
	"github.com/pbs-plus/pbs-plus/internal/server/mtf/mtfdb/mtfquery"
	"github.com/pbs-plus/pbs-plus/internal/sqldb"
)

func (d *Store) ListMediaFamilies(ctx context.Context) ([]MediaFamily, error) {
	rows, err := d.readQueries.ListMediaFamilies(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]MediaFamily, 0, len(rows))
	for _, r := range rows {
		out = append(out, d.enrichFamily(ctx, familyFromRow(r)))
	}
	return out, nil
}

func (d *Store) GetMediaFamily(ctx context.Context, id int64) (MediaFamily, error) {
	r, err := d.readQueries.GetMediaFamily(ctx, id)
	if err != nil {
		return MediaFamily{}, mapErr(err, "media family")
	}
	return d.enrichFamily(ctx, familyFromRow(r)), nil
}

func (d *Store) enrichFamily(ctx context.Context, f MediaFamily) MediaFamily {
	carts, err := d.readQueries.ListCartridgesByFamily(ctx, f.ID)
	if err != nil {
		log.Error(err, "")
	}
	f.CartridgeCount = len(carts)
	dsets, err := d.readQueries.ListDataSetsByFamily(ctx, f.ID)
	if err != nil {
		log.Error(err, "")
	}
	f.DataSetCount = len(dsets)
	if f.Name == "" {
		f.Name = fmt.Sprintf("Media-Family-%d", f.ID)
	}
	return f
}

func familyFromRow(r mtfquery.MediaFamily) MediaFamily {
	return MediaFamily{
		ID:          r.ID,
		Name:        sqldb.FromNullString(r.Name),
		TotalTapes:  int(sqldb.FromNullInt64(r.TotalTapes)),
		HasCatalog:  sqldb.FromNullInt64ToBool(r.HasCatalog),
		LastScanned: sqldb.FromNullInt64(r.LastScanned),
		CreatedAt:   sqldb.FromNullInt64(r.CreatedAt),
	}
}

func (d *Store) ListCartridges(ctx context.Context) ([]Cartridge, error) {
	rows, err := d.readQueries.ListCartridges(ctx)
	if err != nil {
		return nil, err
	}
	famNames := d.familyNameCache(ctx)
	out := make([]Cartridge, 0, len(rows))
	for _, r := range rows {
		c := cartridgeFromRow(r)
		c.MediaFamilyName = famNames[c.MediaFamilyID]
		out = append(out, c)
	}
	return out, nil
}

func (d *Store) ListCartridgesByFamily(ctx context.Context, familyID int64) ([]Cartridge, error) {
	rows, err := d.readQueries.ListCartridgesByFamily(ctx, familyID)
	if err != nil {
		return nil, err
	}
	out := make([]Cartridge, 0, len(rows))
	for _, r := range rows {
		out = append(out, cartridgeFromRow(r))
	}
	return out, nil
}

func (d *Store) GetCartridge(ctx context.Context, barcode string) (Cartridge, error) {
	r, err := d.readQueries.GetCartridge(ctx, barcode)
	if err != nil {
		return Cartridge{}, mapErr(err, "cartridge")
	}
	return cartridgeFromRow(r), nil
}

func (d *Store) DeleteCartridge(ctx context.Context, barcode string) error {
	_, err := d.queries.DeleteCartridge(ctx, barcode)
	return err
}

func cartridgeFromRow(r mtfquery.MtfCartridge) Cartridge {
	return Cartridge{
		Barcode:         r.Barcode,
		Label:           sqldb.FromNullString(r.Label),
		MediaFamilyID:   r.MediaFamilyID,
		Sequence:        int(sqldb.FromNullInt64(r.Sequence)),
		Role:            sqldb.FromNullString(r.Role),
		CatalogType:     int(sqldb.FromNullInt64(r.CatalogType)),
		IsBkfFile:       sqldb.FromNullInt64ToBool(r.IsBkfFile),
		SourcePath:      sqldb.FromNullString(r.SourcePath),
		Volumes:         int(sqldb.FromNullInt64(r.Volumes)),
		Directories:     int(sqldb.FromNullInt64(r.Directories)),
		Files:           int(sqldb.FromNullInt64(r.Files)),
		EmptyFiles:      int(sqldb.FromNullInt64(r.EmptyFiles)),
		FileBytes:       sqldb.FromNullInt64(r.FileBytes),
		SparseFiles:     int(sqldb.FromNullInt64(r.SparseFiles)),
		CompressedFiles: int(sqldb.FromNullInt64(r.CompressedFiles)),
		EncryptedFiles:  int(sqldb.FromNullInt64(r.EncryptedFiles)),
		HasCatalog:      sqldb.FromNullInt64ToBool(r.HasCatalog),
		CatalogBytes:    sqldb.FromNullInt64(r.CatalogBytes),
		SetsClosed:      int(sqldb.FromNullInt64(r.SetsClosed)),
		Status:          sqldb.FromNullString(r.Status),
		LastScanned:     sqldb.FromNullInt64(r.LastScanned),
		CreatedAt:       sqldb.FromNullInt64(r.CreatedAt),
	}
}

func (d *Store) ListAllDataSets(ctx context.Context) ([]DataSet, error) {
	rows, err := d.readQueries.ListAllDataSets(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]DataSet, 0, len(rows))
	for _, r := range rows {
		out = append(out, dataSetFromRow(r))
	}
	return out, nil
}

func (d *Store) ListDataSetsByFamily(ctx context.Context, familyID int64) ([]DataSet, error) {
	rows, err := d.readQueries.ListDataSetsByFamily(ctx, familyID)
	if err != nil {
		return nil, err
	}
	out := make([]DataSet, 0, len(rows))
	for _, r := range rows {
		ds := dataSetFromRow(r)
		vols, err := d.readQueries.ListVolumesByDataSet(ctx, r.ID)
		if err != nil {
			log.Error(err, "")
		}
		ds.Volumes = volumesFromRows(vols)
		tapes, err := d.readQueries.ListDataSetTapes(ctx, r.ID)
		if err != nil {
			log.Error(err, "")
		}
		ds.Tapes = dataSetTapesFromRows(tapes)
		out = append(out, ds)
	}
	return out, nil
}

func (d *Store) GetDataSet(ctx context.Context, id int64) (DataSet, error) {
	r, err := d.readQueries.GetDataSet(ctx, id)
	if err != nil {
		return DataSet{}, mapErr(err, "data set")
	}
	ds := dataSetFromRow(r)
	vols, err := d.readQueries.ListVolumesByDataSet(ctx, r.ID)
	if err != nil {
		log.Error(err, "")
	}
	ds.Volumes = volumesFromRows(vols)
	tapes, err := d.readQueries.ListDataSetTapes(ctx, r.ID)
	if err != nil {
		log.Error(err, "")
	}
	ds.Tapes = dataSetTapesFromRows(tapes)
	return ds, nil
}

func (d *Store) SetDataSetSsetPba(ctx context.Context, id int64, pba int64) error {
	_, err := d.queries.UpdateDataSetSsetPba(ctx, mtfquery.UpdateDataSetSsetPbaParams{
		SsetPba: pba,
		ID:      id,
	})
	return err
}

func dataSetFromRow(r mtfquery.DataSet) DataSet {
	return DataSet{
		ID:             r.ID,
		MediaFamilyID:  r.MediaFamilyID,
		SetNumber:      int(sqldb.FromNullInt64(r.SetNumber)),
		Name:           sqldb.FromNullString(r.Name),
		Description:    sqldb.FromNullString(r.Description),
		Owner:          sqldb.FromNullString(r.Owner),
		MachineName:    sqldb.FromNullString(r.MachineName),
		WriteTime:      sqldb.FromNullInt64(r.WriteTime),
		NumDirectories: int(sqldb.FromNullInt64(r.NumDirectories)),
		NumFiles:       int(sqldb.FromNullInt64(r.NumFiles)),
		NumCorrupt:     int(sqldb.FromNullInt64(r.NumCorrupt)),
		Size:           sqldb.FromNullInt64(r.Size),
		SSETPBA:        r.SsetPba,
		FirstMediaSeq:  int(sqldb.FromNullInt64(r.FirstMediaSeq)),
		SourceMediaSeq: int(sqldb.FromNullInt64(r.SourceMediaSeq)),
	}
}

func volumesFromRows(rows []mtfquery.DataSetVolume) []DataSetVolume {
	out := make([]DataSetVolume, 0, len(rows))
	for _, r := range rows {
		out = append(out, DataSetVolume{
			ID:              r.ID,
			DataSetID:       r.DataSetID,
			Device:          sqldb.FromNullString(r.Device),
			VolumeLabel:     sqldb.FromNullString(r.VolumeLabel),
			MachineName:     sqldb.FromNullString(r.MachineName),
			MappedNamespace: sqldb.FromNullString(r.MappedNamespace),
		})
	}
	return out
}

func dataSetTapesFromRows(rows []mtfquery.DataSetTape) []DataSetTape {
	out := make([]DataSetTape, 0, len(rows))
	for _, r := range rows {
		out = append(out, DataSetTape{
			ID:        r.ID,
			DataSetID: r.DataSetID,
			MediaSeq:  r.MediaSeq,
			SSETPBA:   r.SsetPba,
		})
	}
	return out
}

func (d *Store) familyNameCache(ctx context.Context) map[int64]string {
	rows, err := d.readQueries.ListMediaFamilies(ctx)
	if err != nil {
		return nil
	}
	m := make(map[int64]string, len(rows))
	for _, r := range rows {
		name := sqldb.FromNullString(r.Name)
		if name == "" {
			name = fmt.Sprintf("Media-Family-%d", r.ID)
		}
		m[r.ID] = name
	}
	return m
}
