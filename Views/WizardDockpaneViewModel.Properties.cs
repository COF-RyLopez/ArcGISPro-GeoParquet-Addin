using ArcGIS.Core.CIM;
using ArcGIS.Desktop.Framework;
using ArcGIS.Desktop.Framework.Contracts;
using ArcGIS.Desktop.Framework.Threading.Tasks;
using ArcGIS.Desktop.Mapping;
using ArcGIS.Core.Geometry;
using System;
using System.Threading.Tasks;
using System.Windows.Input;
using System.Collections.Generic;
using System.Collections.ObjectModel;
using System.ComponentModel;
using System.Runtime.CompilerServices;
using System.Linq;
using System.Data;
using DuckDBGeoparquet.Models;
using DuckDBGeoparquet.Services;
using Microsoft.Win32;
using ArcGIS.Desktop.Catalog;
using System.Net.Http;
using System.Text.Json;
using System.Text;
using System.IO;
using System.Windows.Forms;
using System.Threading;
using ArcGIS.Desktop.Core;
using System.Net;
using System.Runtime.InteropServices;
using Microsoft.Win32.SafeHandles;


namespace DuckDBGeoparquet.Views
{
    internal partial class WizardDockpaneViewModel : DockPane
    {
        #region Properties
        private string _latestRelease;
        public string LatestRelease
        {
            get => _latestRelease;
            set => SetProperty(ref _latestRelease, value);
        }

        private string _releaseStatusText = "Checking published releases...";
        public string ReleaseStatusText
        {
            get => _releaseStatusText;
            set => SetProperty(ref _releaseStatusText, value);
        }

        private bool _isManualReleaseEntryVisible;
        public bool IsManualReleaseEntryVisible
        {
            get => _isManualReleaseEntryVisible;
            set => SetProperty(ref _isManualReleaseEntryVisible, value);
        }

        private string _manualReleaseText;
        public string ManualReleaseText
        {
            get => _manualReleaseText;
            set
            {
                if (SetProperty(ref _manualReleaseText, value))
                {
                    (ApplyManualReleaseCommand as RelayCommand)?.RaiseCanExecuteChanged();
                }
            }
        }

        private ObservableCollection<SelectableThemeItem> _themes;
        public ObservableCollection<SelectableThemeItem> Themes
        {
            get => _themes;
            private set => SetProperty(ref _themes, value);
        }

        private string _selectedTheme;
        public string SelectedTheme
        {
            get => _selectedTheme;
            set
            {
                SetProperty(ref _selectedTheme, value);
                (LoadDataCommand as RelayCommand)?.RaiseCanExecuteChanged();
                (RefreshReleaseCommand as RelayCommand)?.RaiseCanExecuteChanged();
                (ShowThemeInfoCommand as RelayCommand)?.RaiseCanExecuteChanged();

                if (value != null && ThemeIcons.TryGetValue(value, out string iconText))
                {
                    ThemeIconText = iconText;
                }
                else
                {
                    ThemeIconText = "GlobeIcon"; // Default icon (globe)
                }

                UpdateThemePreview();
            }
        }

        private int _selectedTabIndex = 0;
        public int SelectedTabIndex
        {
            get => _selectedTabIndex;
            set
            {
                if (SetProperty(ref _selectedTabIndex, value))
                {
                    UpdateNavigation();
                    NotifyPropertyChanged(nameof(IsFooterVisible));
                }
            }
        }

        /// <summary>Select Data has its own Add to map button, so the footer shows
        /// there only while something is running and can be cancelled.</summary>
        public bool IsFooterVisible => SelectedTabIndex != (int)WizardTab.SelectData || IsWorking;

        private string _nextButtonText = "Add to map";
        public string NextButtonText
        {
            get => _nextButtonText;
            set => SetProperty(ref _nextButtonText, value);
        }

        private bool _isNextButtonVisible = false;
        public bool IsNextButtonVisible
        {
            get => _isNextButtonVisible;
            set => SetProperty(ref _isNextButtonVisible, value);
        }

        private bool _isBackButtonVisible = false;
        public bool IsBackButtonVisible
        {
            get => _isBackButtonVisible;
            set => SetProperty(ref _isBackButtonVisible, value);
        }

        private void UpdateNavigation()
        {
            switch ((WizardTab)SelectedTabIndex)
            {
                case WizardTab.SelectData:
                    IsBackButtonVisible = false;
                    IsNextButtonVisible = false;
                    break;
                case WizardTab.Preview:
                    IsBackButtonVisible = true;
                    IsNextButtonVisible = true;
                    NextButtonText = "Add to map";
                    break;
                case WizardTab.Status:
                    IsBackButtonVisible = false;
                    IsNextButtonVisible = true;
                    NextButtonText = "Finish";
                    break;
            }
        }

        private string _statusText = "Initializing...";
        public string StatusText
        {
            get => _statusText;
            set => SetProperty(ref _statusText, value);
        }

        private double _progressValue;
        public double ProgressValue
        {
            get => _progressValue;
            set => SetProperty(ref _progressValue, value);
        }

        private StringBuilder _logOutput;
        public StringBuilder LogOutput
        {
            get => _logOutput;
            set => SetProperty(ref _logOutput, value);
        }

        private string _logOutputText;
        public string LogOutputText
        {
            get => _logOutputText;
            set => SetProperty(ref _logOutputText, value);
        }

        private bool _useCurrentMapExtent = true;
        public bool UseCurrentMapExtent
        {
            get => _useCurrentMapExtent;
            set
            {
                SetProperty(ref _useCurrentMapExtent, value);
                if (value) ClearOtherExtentSources();
                RaiseExtentSourceCommandsCanExecuteChanged();
            }
        }

        /// <summary>
        /// Keeps the six area options mutually exclusive. Setting a flag
        /// to false never cascades (each setter only clears others on true), so
        /// this cannot recurse.
        /// </summary>
        private void ClearOtherExtentSources([CallerMemberName] string keep = null)
        {
            if (keep != nameof(UseCurrentMapExtent)) UseCurrentMapExtent = false;
            if (keep != nameof(UseCustomExtent)) UseCustomExtent = false;
            if (keep != nameof(UseTypedExtent)) UseTypedExtent = false;
            if (keep != nameof(UseLayerExtent)) UseLayerExtent = false;
            if (keep != nameof(UsePolygonExtent)) UsePolygonExtent = false;
            if (keep != nameof(UseSelectedFeatureExtent)) UseSelectedFeatureExtent = false;
        }

        private void RaiseExtentSourceCommandsCanExecuteChanged()
        {
            (SetCustomExtentCommand as RelayCommand)?.RaiseCanExecuteChanged();
            (DrawPolygonCommand as RelayCommand)?.RaiseCanExecuteChanged();
            (UseSelectedFeaturesCommand as RelayCommand)?.RaiseCanExecuteChanged();
            NotifyPropertyChanged(nameof(SelectedAreaOption));
            NotifyPropertyChanged(nameof(FilterSectionHeader));
        }

        public IReadOnlyList<AreaOption> AreaOptions => AreaOption.All;

        /// <summary>The "Where?" list's choice, kept in the Use*Extent flags the
        /// download reads.</summary>
        public AreaOption SelectedAreaOption
        {
            get => AreaOption.For(
                UseCustomExtent ? ExtentSource.Custom
                : UseTypedExtent ? ExtentSource.Typed
                : UseLayerExtent ? ExtentSource.Layer
                : UsePolygonExtent ? ExtentSource.Polygon
                : UseSelectedFeatureExtent ? ExtentSource.SelectedFeature
                : ExtentSource.Map);
            set
            {
                if (value == null || value == SelectedAreaOption) return;
                switch (value.Source)
                {
                    case ExtentSource.Map: UseCurrentMapExtent = true; break;
                    case ExtentSource.Custom: UseCustomExtent = true; break;
                    case ExtentSource.Typed: UseTypedExtent = true; break;
                    case ExtentSource.Layer: UseLayerExtent = true; break;
                    case ExtentSource.Polygon: UsePolygonExtent = true; break;
                    case ExtentSource.SelectedFeature: UseSelectedFeatureExtent = true; break;
                }
            }
        }

        /// <summary>The filter stays set between downloads, so the closed section
        /// says when it will change what is downloaded.</summary>
        public string FilterSectionHeader =>
            !string.IsNullOrWhiteSpace(AttributeFilter) || (ClipToAoiPolygon && IsPolygonAoiMode)
                ? "Filter and clip (on)"
                : "Filter and clip";

        private string _attributeFilter = "";
        /// <summary>Optional WHERE-clause fragment applied to downloads and
        /// previews. Validated by GeoParquetSql.ValidateAttributeFilter before
        /// any query runs.</summary>
        public string AttributeFilter
        {
            get => _attributeFilter;
            set { if (SetProperty(ref _attributeFilter, value)) NotifyPropertyChanged(nameof(FilterSectionHeader)); }
        }

        private bool _useCustomExtent = false;
        public bool UseCustomExtent
        {
            get => _useCustomExtent;
            set
            {
                SetProperty(ref _useCustomExtent, value);
                if (value) ClearOtherExtentSources();
                RaiseExtentSourceCommandsCanExecuteChanged();
            }
        }

        private bool _useTypedExtent;
        /// <summary>Typed WGS84 bounding box (four coordinate fields).</summary>
        public bool UseTypedExtent
        {
            get => _useTypedExtent;
            set
            {
                SetProperty(ref _useTypedExtent, value);
                if (value) ClearOtherExtentSources();
                RaiseExtentSourceCommandsCanExecuteChanged();
            }
        }

        private string _typedExtentWest = "";
        public string TypedExtentWest
        {
            get => _typedExtentWest;
            set { if (SetProperty(ref _typedExtentWest, value ?? "")) NotifyPropertyChanged(nameof(TypedExtentStatus)); }
        }

        private string _typedExtentSouth = "";
        public string TypedExtentSouth
        {
            get => _typedExtentSouth;
            set { if (SetProperty(ref _typedExtentSouth, value ?? "")) NotifyPropertyChanged(nameof(TypedExtentStatus)); }
        }

        private string _typedExtentEast = "";
        public string TypedExtentEast
        {
            get => _typedExtentEast;
            set { if (SetProperty(ref _typedExtentEast, value ?? "")) NotifyPropertyChanged(nameof(TypedExtentStatus)); }
        }

        private string _typedExtentNorth = "";
        public string TypedExtentNorth
        {
            get => _typedExtentNorth;
            set { if (SetProperty(ref _typedExtentNorth, value ?? "")) NotifyPropertyChanged(nameof(TypedExtentStatus)); }
        }

        /// <summary>Live validation feedback for the typed bbox fields.</summary>
        public string TypedExtentStatus
        {
            get
            {
                if (string.IsNullOrWhiteSpace(TypedExtentWest) && string.IsNullOrWhiteSpace(TypedExtentSouth) &&
                    string.IsNullOrWhiteSpace(TypedExtentEast) && string.IsNullOrWhiteSpace(TypedExtentNorth))
                    return "Enter decimal degrees (WGS84), e.g. West -119.9, South 36.6, East -119.6, North 36.9.";
                string error = GeographicBounds.TryParseBbox(TypedExtentWest, TypedExtentSouth, TypedExtentEast, TypedExtentNorth, out var bounds);
                return error ?? $"Valid extent: {bounds.XMin:F4}, {bounds.YMin:F4} to {bounds.XMax:F4}, {bounds.YMax:F4}";
            }
        }

        /// <summary>The typed bbox when valid, else null.</summary>
        internal ExtentBounds GetTypedExtentOrNull() =>
            GeographicBounds.TryParseBbox(TypedExtentWest, TypedExtentSouth, TypedExtentEast, TypedExtentNorth, out var bounds) == null
                ? bounds : null;

        private bool _useLayerExtent;
        /// <summary>Use a chosen map layer's full extent as the download area.</summary>
        public bool UseLayerExtent
        {
            get => _useLayerExtent;
            set
            {
                SetProperty(ref _useLayerExtent, value);
                if (value)
                {
                    ClearOtherExtentSources();
                    _ = RefreshExtentLayersAsync();
                }
                RaiseExtentSourceCommandsCanExecuteChanged();
            }
        }

        private ObservableCollection<Layer> _availableExtentLayers = new();
        public ObservableCollection<Layer> AvailableExtentLayers
        {
            get => _availableExtentLayers;
            private set => SetProperty(ref _availableExtentLayers, value);
        }

        private Layer _selectedExtentLayer;
        public Layer SelectedExtentLayer
        {
            get => _selectedExtentLayer;
            set => SetProperty(ref _selectedExtentLayer, value);
        }

        private bool _usePolygonExtent;
        /// <summary>Use a polygon drawn on the map as the download area.</summary>
        public bool UsePolygonExtent
        {
            get => _usePolygonExtent;
            set
            {
                SetProperty(ref _usePolygonExtent, value);
                if (value) ClearOtherExtentSources();
                RaiseExtentSourceCommandsCanExecuteChanged();
                NotifyPropertyChanged(nameof(IsPolygonAoiMode));
            }
        }

        /// <summary>True when the download area is an exact polygon (drawn or
        /// from selected features) — the modes the clip checkbox applies to.</summary>
        public bool IsPolygonAoiMode => UsePolygonExtent || UseSelectedFeatureExtent;

        private bool _clipToAoiPolygon;
        /// <summary>When true, downloaded geometries are clipped to the drawn
        /// polygon (applies to the ingest, so the _source archive and display
        /// layers both reflect it). Off by default: whole features are kept.</summary>
        public bool ClipToAoiPolygon
        {
            get => _clipToAoiPolygon;
            set { if (SetProperty(ref _clipToAoiPolygon, value)) NotifyPropertyChanged(nameof(FilterSectionHeader)); }
        }

        private bool _hasAoiPolygon;
        public bool HasAoiPolygon
        {
            get => _hasAoiPolygon;
            private set => SetProperty(ref _hasAoiPolygon, value);
        }

        private string _aoiPolygonDisplay = "No polygon drawn";
        public string AoiPolygonDisplay
        {
            get => _aoiPolygonDisplay;
            private set => SetProperty(ref _aoiPolygonDisplay, value);
        }

        /// <summary>WGS84 WKT of the drawn AOI polygon (built by
        /// GeoParquetSql.BuildPolygonWkt), or null when none is drawn.</summary>
        private string _aoiPolygonWkt;

        /// <summary>WGS84 envelope of the drawn AOI polygon.</summary>
        private Envelope _aoiPolygonEnvelope;

        private bool _useSelectedFeatureExtent;
        /// <summary>Use the union of the map's selected polygon features (a
        /// county, city, parcel...) as the download area.</summary>
        public bool UseSelectedFeatureExtent
        {
            get => _useSelectedFeatureExtent;
            set
            {
                SetProperty(ref _useSelectedFeatureExtent, value);
                if (value) ClearOtherExtentSources();
                RaiseExtentSourceCommandsCanExecuteChanged();
                NotifyPropertyChanged(nameof(IsPolygonAoiMode));
            }
        }

        private bool _hasSelectedFeatureAoi;
        public bool HasSelectedFeatureAoi
        {
            get => _hasSelectedFeatureAoi;
            private set => SetProperty(ref _hasSelectedFeatureAoi, value);
        }

        private string _selectedFeatureAoiDisplay = "No features captured";
        public string SelectedFeatureAoiDisplay
        {
            get => _selectedFeatureAoiDisplay;
            private set => SetProperty(ref _selectedFeatureAoiDisplay, value);
        }

        /// <summary>WGS84 WKT of the captured selected-feature area (exported
        /// by ArcGIS from the map selection), or null when none captured.</summary>
        private string _selectedFeatureWkt;

        /// <summary>WGS84 envelope of the captured selected-feature area.</summary>
        private Envelope _selectedFeatureEnvelope;

        private bool _isLoading = true;
        public bool IsLoading
        {
            get => _isLoading;
            set
            {
                SetProperty(ref _isLoading, value);
                (NextCommand as RelayCommand)?.RaiseCanExecuteChanged();
                (LoadDataCommand as RelayCommand)?.RaiseCanExecuteChanged();
                RaisePreviewCommandsCanExecuteChanged();
            }
        }

        private Envelope _customExtent;
        public Envelope CustomExtent
        {
            get => _customExtent;
            set
            {
                SetProperty(ref _customExtent, value);
                // Update the display string and has-extent flag when extent changes
                HasCustomExtent = value != null;
                UpdateCustomExtentDisplay();
            }
        }

        private bool _hasCustomExtent;
        public bool HasCustomExtent
        {
            get => _hasCustomExtent;
            set => SetProperty(ref _hasCustomExtent, value);
        }

        private string _customExtentDisplay = "No custom extent set";
        public string CustomExtentDisplay
        {
            get => _customExtentDisplay;
            set => SetProperty(ref _customExtentDisplay, value);
        }

        private string _estimatedFeatures = "--";
        public string EstimatedFeatures
        {
            get => _estimatedFeatures;
            set => SetProperty(ref _estimatedFeatures, value);
        }

        private string _estimatedSize = "--";
        public string EstimatedSize
        {
            get => _estimatedSize;
            set => SetProperty(ref _estimatedSize, value);
        }

        private string _themeIconText = "GlobeIcon"; // Default icon (globe)
        public string ThemeIconText
        {
            get => _themeIconText;
            set => SetProperty(ref _themeIconText, value);
        }

        private string _dataOutputPath;
        public string DataOutputPath
        {
            get => _dataOutputPath;
            set
            {
                SetProperty(ref _dataOutputPath, value);
                NotifyPropertyChanged(nameof(HasCustomDownloadFolder));
            }
        }

        /// <summary>Whether downloads go to a folder the user picked, which every project then uses.</summary>
        public bool HasCustomDownloadFolder => !string.IsNullOrWhiteSpace(_customDataOutputPath);

        private string _selectedCompression = new AddinSettings().EffectiveCompression(ArcGISProVersionHelper.IsPro36OrLater);
        public string SelectedCompression
        {
            get => _selectedCompression;
            set { if (SetProperty(ref _selectedCompression, value)) PersistAddinSettings(); }
        }

        public const string GeoParquetVersion1xOption = "1.x (default)";
        public const string GeoParquetVersion2Option = "2.0";

        private string _selectedGeoParquetVersion = GeoParquetVersion1xOption;
        public string SelectedGeoParquetVersion
        {
            get => _selectedGeoParquetVersion;
            set { if (SetProperty(ref _selectedGeoParquetVersion, value)) PersistAddinSettings(); }
        }

        public List<string> GeoParquetVersionOptions => new List<string>
        {
            GeoParquetVersion1xOption,
            GeoParquetVersion2Option
        };

        /// <summary>DuckDB COPY GEOPARQUET_VERSION token for the current UI selection.</summary>
        public string SelectedGeoParquetCopyVersion =>
            GeoParquetSql.NormalizeGeoParquetVersion(_selectedGeoParquetVersion);

        private bool _addSourceProvenanceFields;
        public bool AddSourceProvenanceFields
        {
            get => _addSourceProvenanceFields;
            set { if (SetProperty(ref _addSourceProvenanceFields, value)) PersistAddinSettings(); }
        }

        private bool _saveToFileGeodatabase;
        public bool SaveToFileGeodatabase
        {
            get => _saveToFileGeodatabase;
            set
            {
                if (SetProperty(ref _saveToFileGeodatabase, value))
                {
                    (BrowseFileGeodatabaseCommand as RelayCommand)?.RaiseCanExecuteChanged();
                    PersistAddinSettings();
                }
            }
        }

        private string _fileGeodatabasePath;
        public string FileGeodatabasePath
        {
            get => _fileGeodatabasePath;
            set { if (SetProperty(ref _fileGeodatabasePath, value)) PersistAddinSettings(); }
        }

        // Available compression options for binding
        public List<string> CompressionOptions => new List<string>(AddinSettings.CompressionOptionsFor(ArcGISProVersionHelper.IsPro36OrLater));

        /// <summary>Folder the user browsed to for downloads; null follows the default per-release folder.</summary>
        private string _customDataOutputPath;

        /// <summary>Download folder: the remembered custom folder, else the default for the current release.</summary>
        private string ResolveDataOutputPath() =>
            AddinSettings.ResolveDataOutputPath(_customDataOutputPath, DeterminedDefaultMfcBasePath, LatestRelease);

        private bool _loadingAddinSettings;

        /// <summary>
        /// Restores the wizard's save preferences (output folder, compression,
        /// GeoParquet version, provenance, file geodatabase) from the settings
        /// store. Proxy and memory live on the GeoParquet Settings sheet.
        /// </summary>
        private void LoadAddinSettings()
        {
            _loadingAddinSettings = true;
            try
            {
                var settings = AddinSettingsStore.Load();
                // Save preferences survive Finish and restarts.
                _customDataOutputPath = settings.CustomDataOutputPath;
                SelectedCompression = settings.EffectiveCompression(ArcGISProVersionHelper.IsPro36OrLater);
                if (GeoParquetVersionOptions.Contains(settings.GeoParquetVersion ?? string.Empty))
                    SelectedGeoParquetVersion = settings.GeoParquetVersion;
                AddSourceProvenanceFields = settings.AddSourceProvenanceFields;
                SaveToFileGeodatabase = settings.SaveToFileGeodatabase;
                FileGeodatabasePath = settings.FileGeodatabasePath;
            }
            catch (Exception ex)
            {
                AddinLog.Write($"LoadAddinSettings failed: {ex.Message}");
            }
            finally
            {
                _loadingAddinSettings = false;
            }
        }

        /// <summary>
        /// Persists the wizard's save preferences. Read-modify-write so the
        /// proxy and memory values owned by the Settings sheet are preserved.
        /// </summary>
        private void PersistAddinSettings()
        {
            if (_loadingAddinSettings)
                return;

            var settings = AddinSettingsStore.Load();
            settings.CustomDataOutputPath = _customDataOutputPath;
            settings.Compression = SelectedCompression;
            settings.GeoParquetVersion = SelectedGeoParquetVersion;
            settings.AddSourceProvenanceFields = AddSourceProvenanceFields;
            settings.SaveToFileGeodatabase = SaveToFileGeodatabase;
            settings.FileGeodatabasePath = FileGeodatabasePath;
            AddinSettingsStore.Save(settings);
        }

        /// <summary>
        /// Re-applies saved add-in settings to the live DuckDB session, if the
        /// wizard (and thus the engine) is running. Called by the Settings
        /// property page after a commit; a not-yet-started engine picks the
        /// saved settings up at initialization.
        /// </summary>
        internal static async Task ReapplyEngineSettingsAsync()
        {
            try
            {
                var dataProcessor = Instance?._dataProcessor;
                if (dataProcessor != null)
                    await dataProcessor.ApplySessionSettingsAsync();
                OvertureHttp.Refresh();
            }
            catch (Exception ex)
            {
                AddinLog.Write($"ReapplyEngineSettingsAsync failed: {ex.Message}");
            }
        }

        // Map purpose / cartography properties
        private static readonly CartographicProfile ProDefaultStyle = new()
        {
            DisplayName = "ArcGIS Pro default",
            Description = "Leaves new layers with ArcGIS Pro's own symbols."
        };

        /// <summary>The "Map style" list: Pro's default first, then every map purpose.</summary>
        public List<CartographicProfile> MapStyleOptions { get; } = [ProDefaultStyle, .. CartographicProfileCatalog.AllProfiles];

        /// <summary>The list's choice; the default entry means no profile.</summary>
        public CartographicProfile SelectedMapStyleOption
        {
            get => SelectedCartographicProfile ?? ProDefaultStyle;
            set
            {
                if (value != null)
                    SelectedCartographicProfile = value == ProDefaultStyle ? null : value;
            }
        }

        private CartographicProfile _selectedCartographicProfile;
        /// <summary>
        /// The user-selected map purpose profile, or null for default ArcGIS Pro symbology.
        /// </summary>
        public CartographicProfile SelectedCartographicProfile
        {
            get => _selectedCartographicProfile;
            set
            {
                if (_selectedCartographicProfile == value) return;
                SetProperty(ref _selectedCartographicProfile, value);
                NotifyPropertyChanged(nameof(IsMapStyleSelected));
                NotifyPropertyChanged(nameof(SelectedMapStyleOption));
                (ApplyMapStyleCommand as RelayCommand)?.RaiseCanExecuteChanged();
            }
        }

        public bool IsMapStyleSelected => _selectedCartographicProfile != null;

        public ICommand ApplyMapStyleCommand { get; private set; }

        private async Task ApplyMapStyleToExistingLayersAsync()
        {
            var profile = SelectedCartographicProfile;
            if (profile == null) return;

            var mapView = ActiveMapResolver.GetMapView();
            if (mapView == null)
            {
                AddToLog("No active map view. Open a map first.");
                return;
            }

            AddToLog($"Applying '{profile.DisplayName}' map purpose to existing layers...");

            int applied = 0;
            int skipped = 0;

            await QueuedTask.Run(() =>
            {
                var map = mapView.Map;
                foreach (var layer in map.GetLayersAsFlattenedList().OfType<FeatureLayer>())
                {
                    if (CartographyService.ApplyStyleToExistingLayer(layer, profile))
                        applied++;
                    else
                        skipped++;
                }
            });

            AddToLog($"Map purpose applied to {applied} layer(s). {skipped} layer(s) unchanged (non-Overture or unrecognized).");
        }

        /// <summary>Saved map view extent (map's SR) before adding layers; restored after add to prevent zoom-out.</summary>
        private Envelope _savedViewExtentForRestore;

        private bool _isSelectAllChecked;
        public bool IsSelectAllChecked
        {
            get => _isSelectAllChecked;
            set
            {
                if (_isSelectAllChecked != value)
                {
                    // SetProperty will update the backing field and notify the UI.
                    SetProperty(ref _isSelectAllChecked, value, nameof(IsSelectAllChecked));
                    // Execute the logic to select/deselect all items based on the new value.
                    ExecuteSelectAllInternal(value);
                }
            }
        }

        private bool _isUpdatingSelectionInternally = false;

        #endregion
    }
}
