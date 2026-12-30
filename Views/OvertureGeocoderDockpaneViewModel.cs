using ArcGIS.Desktop.Core.Events;
using ArcGIS.Core.CIM;
using ArcGIS.Core.Geometry;
using ArcGIS.Desktop.Framework;
using ArcGIS.Desktop.Framework.Contracts;
using ArcGIS.Desktop.Framework.Threading.Tasks;
using ArcGIS.Desktop.Mapping;
using DuckDBGeoparquet.Models;
using DuckDBGeoparquet.Services;
using System;
using System.Collections.Generic;
using System.Collections.ObjectModel;
using System.ComponentModel;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Input;

namespace DuckDBGeoparquet.Views
{
    internal class OvertureGeocoderDockpaneViewModel : DockPane
    {
        private const string DockPaneId = "DuckDBGeoparquet_Views_OvertureGeocoderDockpane_V2";
        private OvertureGeocoderService _geocoderService;
        private readonly List<IDisposable> _candidateOverlays = [];
        private readonly List<IDisposable> _selectionOverlays = [];
        private string _searchQuery;
        private GeocodeCandidate _selectedCandidate;
        private string _statusText = "Starting the geocoder...";
        private bool _isSearching;
        private bool _isBuildingLocator;
        private bool _isAddingToMap;
        private bool _isGeocodingFile;
        private bool _suppressSelectionZoom;
        private bool _useLocatorSearch;
        private string _locatorStatusText = "Locator not built.";

        public OvertureGeocoderDockpaneViewModel()
        {
            Results = [];
            SelectedCandidates = [];

            if (DesignerProperties.GetIsInDesignMode(new DependencyObject()))
            {
                SearchQuery = "123 Main St";
                Results.Add(new GeocodeCandidate
                {
                    DisplayLabel = "123 Main St, Sample City, CA, 93721, US",
                    Latitude = 36.7378,
                    Longitude = -119.7871,
                    SourceType = "Address",
                    MatchTier = "exact",
                    ConfidenceTier = "High",
                    Score = 300
                });
                SelectedCandidate = Results.FirstOrDefault();
                SelectedCandidates.Add(SelectedCandidate);
                return;
            }

            InitializeRuntime();
            ProjectOpenedEvent.Subscribe(OnProjectOpened);
        }

        // The pane outlives the project it was opened in: its data and locator belong to the new one.
        private void OnProjectOpened(ProjectEventArgs args) => FrameworkApplication.Current.Dispatcher.InvokeAsync(() =>
        {
            RefreshLocatorStatus();
            _ = RefreshDataStatusAsync();
        });

        protected override async Task InitializeAsync()
        {
            try
            {
                _geocoderService ??= new OvertureGeocoderService();
                await _geocoderService.InitializeAsync();
                RefreshLocatorStatus();
                StatusText = "Ready to search.";
                await RefreshDataStatusAsync();
            }
            catch (Exception ex)
            {
                StatusText = $"Geocoder initialization failed: {ex.Message}";
            }
        }

        protected override void OnShow(bool isVisible)
        {
            base.OnShow(isVisible);
            if (isVisible)
                _ = RefreshDataStatusAsync();
        }

        // Coming back from the Data Loader: pick up a download made since the last look.
        protected override void OnActivate(bool isActive)
        {
            base.OnActivate(isActive);
            if (isActive)
                _ = RefreshDataStatusAsync();
        }

        private async Task RefreshDataStatusAsync()
        {
            try
            {
                NeedsOvertureDownload = !await Task.Run(OvertureGeocoderService.HasSearchableData);
            }
            catch (Exception ex)
            {
                AddinLog.Write($"Geocoder data check failed: {ex.Message}");
            }
        }

        /// <summary>Pro calls this for the pane's ? button and F1.</summary>
        protected override void OnHelpRequested() => PaneHelp.Open(PaneHelp.Geocoder);

        public static void Show() => DockPaneHelper.Activate<OvertureGeocoderDockpaneViewModel>(DockPaneId);

        public ObservableCollection<GeocodeCandidate> Results { get; }
        public ObservableCollection<GeocodeCandidate> SelectedCandidates { get; }

        public string SearchQuery
        {
            get => _searchQuery;
            set
            {
                if (SetProperty(ref _searchQuery, value))
                {
                    (SearchAddressCommand as RelayCommand)?.RaiseCanExecuteChanged();
                }
            }
        }

        public GeocodeCandidate SelectedCandidate
        {
            get => _selectedCandidate;
            set
            {
                if (SetProperty(ref _selectedCandidate, value))
                {
                    RaiseResultCommandStatesChanged();
                    if (value != null && !_suppressSelectionZoom)
                    {
                        // Like Pro's Locate pane: clicking a result zooms to it.
                        _ = ZoomToSelectedAsync();
                    }
                }
            }
        }

        public string StatusText
        {
            get => _statusText;
            set => SetProperty(ref _statusText, value);
        }

        public bool HasResults => Results.Count > 0;

        private bool _needsOvertureDownload;
        /// <summary>True when this project has no downloaded addresses or places to search.</summary>
        public bool NeedsOvertureDownload
        {
            get => _needsOvertureDownload;
            private set => SetProperty(ref _needsOvertureDownload, value);
        }

        public string LocatorStatusText
        {
            get => _locatorStatusText;
            set => SetProperty(ref _locatorStatusText, value);
        }

        public bool UseLocatorSearch
        {
            get => _useLocatorSearch;
            set
            {
                if (SetProperty(ref _useLocatorSearch, value))
                {
                    if (_geocoderService != null)
                    {
                        _geocoderService.PreferLocatorSearch = value;
                    }
                }
            }
        }

        public ICommand OpenDataLoaderCommand { get; private set; }
        public ICommand SearchAddressCommand { get; private set; }
        public ICommand ZoomToSelectedCommand { get; private set; }
        public ICommand ClearResultsCommand { get; private set; }
        public ICommand AddResultsToMapCommand { get; private set; }
        public ICommand GeocodeFileCommand { get; private set; }
        public ICommand BuildLocatorCommand { get; private set; }
        public ICommand SaveLocatorCommand { get; private set; }
        public ICommand RefreshLocatorStatusCommand { get; private set; }

        private void InitializeRuntime()
        {
            _geocoderService = new OvertureGeocoderService();

            OpenDataLoaderCommand = new RelayCommand(() => WizardDockpaneViewModel.ShowFocused(null));
            SearchAddressCommand = new RelayCommand(async () => await SearchAsync(), () => !_isSearching && !_isAddingToMap && !_isGeocodingFile && !string.IsNullOrWhiteSpace(SearchQuery));
            ZoomToSelectedCommand = new RelayCommand(async () => await ZoomToSelectedAsync(), () => GetSelectedCandidatesForAction().Count > 0);
            ClearResultsCommand = new RelayCommand(ClearResults);
            AddResultsToMapCommand = new RelayCommand(async () => await AddResultsToMapAsync(), () => !_isSearching && !_isAddingToMap && !_isGeocodingFile && Results.Count > 0);
            GeocodeFileCommand = new RelayCommand(async () => await GeocodeFileAsync(), () => !_isSearching && !_isAddingToMap && !_isGeocodingFile);
            BuildLocatorCommand = new RelayCommand(async () => await BuildLocatorAsync(), () => !_isBuildingLocator);
            SaveLocatorCommand = new RelayCommand(async () => await SaveLocatorAsync(), () => !_isBuildingLocator && _geocoderService?.IsLocatorReady() == true);
            RefreshLocatorStatusCommand = new RelayCommand(RefreshLocatorStatus);
        }

        private void RaiseResultCommandStatesChanged()
        {
            (ZoomToSelectedCommand as RelayCommand)?.RaiseCanExecuteChanged();
            (AddResultsToMapCommand as RelayCommand)?.RaiseCanExecuteChanged();
        }

        private void RaiseFileWorkflowCommandStatesChanged()
        {
            (SearchAddressCommand as RelayCommand)?.RaiseCanExecuteChanged();
            (AddResultsToMapCommand as RelayCommand)?.RaiseCanExecuteChanged();
            (GeocodeFileCommand as RelayCommand)?.RaiseCanExecuteChanged();
        }

        internal void SetSelectedCandidates(IEnumerable<GeocodeCandidate> candidates)
        {
            SelectedCandidates.Clear();
            foreach (var candidate in candidates.Where(c => c != null))
            {
                SelectedCandidates.Add(candidate);
            }

            RaiseResultCommandStatesChanged();
        }

        private List<GeocodeCandidate> GetSelectedCandidatesForAction()
        {
            var selected = SelectedCandidates.Where(HasUsableLocation).ToList();
            if (selected.Count == 0 && HasUsableLocation(SelectedCandidate))
            {
                selected.Add(SelectedCandidate);
            }

            return selected;
        }

        private List<GeocodeCandidate> GetCandidatesToWrite()
        {
            var selected = SelectedCandidates.ToList();
            return selected.Count > 0 ? selected : Results.ToList();
        }

        /// <summary>
        /// Writes the current search results to a point feature class in the
        /// project geodatabase and adds it to the map (Locate pane's
        /// "Add To Feature Class" behavior).
        /// </summary>
        private async Task AddResultsToMapAsync()
        {
            if (Results.Count == 0)
            {
                StatusText = "No results to add — run a search first.";
                return;
            }

            _isAddingToMap = true;
            RaiseFileWorkflowCommandStatesChanged();
            try
            {
                bool usingSelectedCandidates = SelectedCandidates.Count > 0;
                var candidatesToWrite = GetCandidatesToWrite();
                if (candidatesToWrite.Count == 0)
                {
                    StatusText = "No results to add — run a search first.";
                    return;
                }

                StatusText = "Adding results to the map...";
                string name = $"OvertureGeocode_{Timestamps.LocalSuffix()}";
                await GeocodeResultWriter.WriteToFeatureClassAsync(candidatesToWrite, name);
                StatusText = usingSelectedCandidates
                    ? $"Added {candidatesToWrite.Count} selected result(s) to the map as '{name}'."
                    : $"Added {candidatesToWrite.Count} result(s) to the map as '{name}'.";
            }
            catch (Exception ex)
            {
                StatusText = $"Could not add results to the map: {ex.Message}";
            }
            finally
            {
                _isAddingToMap = false;
                RaiseFileWorkflowCommandStatesChanged();
            }
        }

        /// <summary>
        /// Matches every row of a table to the downloaded Overture addresses and adds the
        /// whole table to the map: all rows, all columns, and what was found for each.
        /// </summary>
        private async Task GeocodeFileAsync()
        {
            string addressFile = UiActions.BrowseForTable("Select a table of addresses to geocode");
            if (addressFile == null)
            {
                return;
            }

            _isGeocodingFile = true;
            RaiseFileWorkflowCommandStatesChanged();
            try
            {
                StatusText = "Reading the table...";
                var table = await _geocoderService.ReadInputTableAsync(addressFile);
                if (table.Rows.Count == 0)
                {
                    StatusText = "The table has no rows.";
                    return;
                }

                var matches = await _geocoderService.MatchTableAsync(table, new Progress<string>(text => StatusText = text));
                StatusText = "Adding the results to the map...";
                string name = await _geocoderService.SaveTableAsync(table, matches, $"OvertureGeocodeFile_{Timestamps.LocalSuffix()}");
                int Count(AddressMatchStatus status) => matches.Count(m => m.Status == status);
                StatusText = $"Matched {Count(AddressMatchStatus.Matched):N0} of {matches.Count:N0} rows. " +
                             $"{Count(AddressMatchStatus.Review):N0} to review, {Count(AddressMatchStatus.Unmatched):N0} not found. " +
                             $"Every row is in the layer '{name}'; see geocode_status and geocode_note in its table.";
            }
            catch (Exception ex)
            {
                StatusText = $"Geocode file failed: {ex.Message}";
            }
            finally
            {
                _isGeocodingFile = false;
                RaiseFileWorkflowCommandStatesChanged();
            }
        }

        private async Task SearchAsync()
        {
            if (string.IsNullOrWhiteSpace(SearchQuery))
            {
                StatusText = "Enter an address query before searching.";
                return;
            }

            _isSearching = true;
            RaiseFileWorkflowCommandStatesChanged();
            StatusText = UseLocatorSearch
                ? "Searching loaded datasets (locator mode enabled with local fallback)..."
                : "Searching loaded Overture address/place datasets...";

            try
            {
                var candidates = await _geocoderService.SearchAsync(SearchQuery, null, 30);

                ClearCandidateOverlays();
                ClearSelectionOverlays();
                SelectedCandidates.Clear();
                _suppressSelectionZoom = true;
                try
                {
                    SelectedCandidate = null;
                }
                finally
                {
                    _suppressSelectionZoom = false;
                }
                Results.Clear();
                foreach (var candidate in candidates)
                {
                    Results.Add(candidate);
                }

                NotifyPropertyChanged(nameof(HasResults));
                RaiseResultCommandStatesChanged();

                if (Results.Count == 0)
                {
                    StatusText = "No address/place matches found in the loaded Overture datasets.";
                    SelectedCandidate = null;
                }
                else
                {
                    await ShowCandidateOverlaysAsync(Results.ToList());
                    StatusText = $"Found {Results.Count} candidate(s) in the loaded Overture datasets.";
                }
            }
            catch (Exception ex)
            {
                StatusText = $"Search failed: {ex.Message}";
            }
            finally
            {
                _isSearching = false;
                RaiseFileWorkflowCommandStatesChanged();
            }
        }

        private async Task BuildLocatorAsync()
        {
            _isBuildingLocator = true;
            RaiseLocatorCommandStatesChanged();
            LocatorStatusText = "Building the locator...";
            try
            {
                var result = await _geocoderService.BuildLocatorAsync(new Progress<string>(text => LocatorStatusText = text));
                LocatorStatusText = result.Message;
                if (result.Succeeded)
                    LocatorStatusText += " " + DescribeLocator();
            }
            catch (Exception ex)
            {
                LocatorStatusText = $"Locator build failed: {ex.Message}";
            }
            finally
            {
                _isBuildingLocator = false;
                RaiseLocatorCommandStatesChanged();
            }
        }

        private async Task SaveLocatorAsync()
        {
            string target = UiActions.BrowseToSaveFile("Save locator",
                "Locator (*.loc)|*.loc|Locator package to share (*.gcpk)|*.gcpk", "OvertureLocator.loc");
            if (target == null)
            {
                return;
            }

            _isBuildingLocator = true;
            RaiseLocatorCommandStatesChanged();
            LocatorStatusText = "Saving the locator...";
            try
            {
                LocatorStatusText = $"Saved to {await _geocoderService.SaveLocatorAsync(target)}.";
            }
            catch (Exception ex)
            {
                LocatorStatusText = $"Could not save the locator: {ex.Message}";
            }
            finally
            {
                _isBuildingLocator = false;
                RaiseLocatorCommandStatesChanged();
            }
        }

        private void RaiseLocatorCommandStatesChanged()
        {
            (BuildLocatorCommand as RelayCommand)?.RaiseCanExecuteChanged();
            (SaveLocatorCommand as RelayCommand)?.RaiseCanExecuteChanged();
        }

        private void RefreshLocatorStatus()
        {
            LocatorStatusText = _geocoderService?.IsLocatorReady() == true ? DescribeLocator() : "Locator not built yet.";
            RaiseLocatorCommandStatesChanged();
        }

        private string DescribeLocator()
        {
            var metadata = _geocoderService.GetLocatorMetadata();
            return $"Built {metadata.LastBuiltUtc.ToLocalTime():g} from the {metadata.ReleaseFolderName} download.";
        }

        private async Task ZoomToSelectedAsync()
        {
            var selected = GetSelectedCandidatesForAction();
            if (selected.Count == 0)
            {
                return;
            }

            var mapView = ActiveMapResolver.GetMapView();
            if (mapView == null)
            {
                StatusText = "Open a map view to zoom to a result.";
                return;
            }

            try
            {
                // Geometry/symbol construction and overlay/zoom must run on the
                // MCT (QueuedTask), not the UI thread that raised the selection.
                var overlays = await QueuedTask.Run(() =>
                {
                    var wgs84 = SpatialReferenceBuilder.CreateSpatialReference(4326);
                    var marker = SymbolFactory.Instance.ConstructPointSymbol(ColorFactory.Instance.RedRGB, 11.0, SimpleMarkerStyle.Circle);
                    var handles = new List<IDisposable>();
                    var points = new List<MapPoint>();

                    foreach (var candidate in selected)
                    {
                        var location = MapPointBuilderEx.CreateMapPoint(candidate.Longitude, candidate.Latitude, wgs84);
                        points.Add(location);
                        handles.Add(mapView.AddOverlay(location, marker.MakeSymbolReference()));
                    }

                    if (points.Count == 1)
                    {
                        mapView.ZoomTo(points[0]);
                    }
                    else
                    {
                        double xmin = points.Min(p => p.X);
                        double ymin = points.Min(p => p.Y);
                        double xmax = points.Max(p => p.X);
                        double ymax = points.Max(p => p.Y);
                        if (xmin == xmax && ymin == ymax)
                        {
                            mapView.ZoomTo(points[0]);
                        }
                        else
                        {
                            mapView.ZoomTo(EnvelopeBuilderEx.CreateEnvelope(xmin, ymin, xmax, ymax, wgs84));
                        }
                    }

                    return handles;
                });

                ClearSelectionOverlays();
                _selectionOverlays.AddRange(overlays);
                StatusText = selected.Count == 1
                    ? $"Zoomed to {selected[0].DisplayLabel}"
                    : $"Zoomed to {selected.Count} selected candidates.";
            }
            catch (Exception ex)
            {
                StatusText = $"Could not zoom to selected result: {ex.Message}";
            }
        }

        private async Task ShowCandidateOverlaysAsync(IReadOnlyList<GeocodeCandidate> candidates)
        {
            ClearCandidateOverlays();

            var mapView = ActiveMapResolver.GetMapView();
            if (mapView == null)
            {
                return;
            }

            var visibleCandidates = candidates
                .Where(HasUsableLocation)
                .Take(100)
                .ToList();
            if (visibleCandidates.Count == 0)
            {
                return;
            }

            var overlays = await QueuedTask.Run(() =>
            {
                var handles = new List<IDisposable>();
                var wgs84 = SpatialReferenceBuilder.CreateSpatialReference(4326);
                var marker = SymbolFactory.Instance.ConstructPointSymbol(
                    new CIMRGBColor { R = 0, G = 122, B = 255, Alpha = 80 },
                    8.0,
                    SimpleMarkerStyle.Circle);

                foreach (var candidate in visibleCandidates)
                {
                    var location = MapPointBuilderEx.CreateMapPoint(candidate.Longitude, candidate.Latitude, wgs84);
                    handles.Add(mapView.AddOverlay(location, marker.MakeSymbolReference()));
                }

                return handles;
            });

            _candidateOverlays.AddRange(overlays);
        }

        private static bool HasUsableLocation(GeocodeCandidate candidate)
        {
            return candidate != null &&
                   !double.IsNaN(candidate.Longitude) &&
                   !double.IsNaN(candidate.Latitude) &&
                   !double.IsInfinity(candidate.Longitude) &&
                   !double.IsInfinity(candidate.Latitude) &&
                   candidate.Longitude >= -180 &&
                   candidate.Longitude <= 180 &&
                   candidate.Latitude >= -90 &&
                   candidate.Latitude <= 90;
        }

        private void ClearCandidateOverlays()
        {
            foreach (var overlay in _candidateOverlays)
            {
                try { overlay.Dispose(); }
                catch (Exception ex) { AddinLog.Write($"Candidate overlay cleanup skipped: {ex.Message}"); }
            }
            _candidateOverlays.Clear();
        }

        private void ClearSelectionOverlays()
        {
            foreach (var overlay in _selectionOverlays)
            {
                try { overlay.Dispose(); }
                catch (Exception ex) { AddinLog.Write($"Selection overlay cleanup skipped: {ex.Message}"); }
            }
            _selectionOverlays.Clear();
        }

        private void ClearResults()
        {
            Results.Clear();
            SelectedCandidates.Clear();
            SelectedCandidate = null;
            ClearCandidateOverlays();
            ClearSelectionOverlays();
            NotifyPropertyChanged(nameof(HasResults));
            RaiseResultCommandStatesChanged();
            StatusText = "Cleared search results.";
        }

        ~OvertureGeocoderDockpaneViewModel()
        {
            ClearCandidateOverlays();
            ClearSelectionOverlays();
            _geocoderService?.Dispose();
        }
    }
}
